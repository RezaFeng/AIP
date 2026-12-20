# -*- coding: utf-8 -*-
"""子代理编排工具实现与 JSON Schema 批处理校验汇总（零反向依赖 delegation.py）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
import json
import re
from typing import Any, Literal, Protocol
from uuid import uuid4

import jsonschema
from pydantic import BaseModel, ConfigDict, Field, create_model, model_validator
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.run import (
    InterruptKind,
    RunCallFailure,
    RunCallKind,
    RunEventType,
    RunExecutionMode,
    RunRuntimeFailureReason,
    RunState,
    RunTriggerSource,
)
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
from app.services.auth.authorization import (
    DelegationLimits,
    ToolDefinition,
    ToolPolicyFacts,
    resolve_delegation_limits,
)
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

ROSTER_PROMPT_LIMIT = 20
MAX_CHILD_INPUT_CHARS = MAX_RUN_INPUT_CHARS
DEFAULT_MAX_SUBAGENTS_PER_WAVE = RunRuntimeSettings().max_subagents_per_wave
DEFAULT_MAX_PARALLEL_SUBAGENTS = RunRuntimeSettings().max_parallel_subagents
ModelTier = Literal["inherit", "fast", "balanced", "reasoning"]

INFRASTRUCTURE_FAILURE_CODES: frozenset[str] = frozenset({
    "lease_expired",
    "lease_monitor_error",
    RunRuntimeFailureReason.WORKER_RESTARTED.value,
    RunRuntimeFailureReason.TOOL_CAPACITY.value,
    "queue_timeout",
    RunCallFailure.CONFIGURATION_ERROR.value,
    RunCallFailure.CONNECTION_FAILED.value,
    RunCallFailure.RATE_LIMITED.value,
})

DELEGATION_CIRCUIT_BREAKER_DIRECTIVE = (
    "会话级子代理委派熔断已触发，严禁继续调用委派工具重试；"
    "请立即基于已有信息向用户汇报进展与故障原因并结束本轮运行。"
)

AD_HOC_SUBAGENT_DEFAULT_PROMPT = (
    "你是由主控助手派生的独立子代理，按受控权限继承所需的工具、技能与工作区能力（默认只读或独立隔离工作区）。"
    "请深入调研并完整、详尽地交付你所负责的子任务成果，提供充分的事实、数据、代码片段与分析依据，切勿人为压缩或省略关键细节；"
    "若产出长篇报告、数据表或源码文件，直接写入 /workspace/output/，运行结束后会自动发布为用户可下载的正式交付物。"
)

_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)


class DelegationTaskIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    agent_id: int | None = Field(default=None, gt=0, description="系统已建专职 Agent ID；留空（null）派生临时子代理时必须提供 role。")
    role: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="临时子代理任务角色短标签（仅 agent_id 为空时填写）。",
        examples=["researcher"],
    )
    system_prompt: str | None = Field(
        default=None,
        max_length=MAX_CHILD_INPUT_CHARS,
        description="临时子代理专属执行指导（仅 agent_id 为空时可选）。",
        examples=["你是一名严谨的金融分析师。"],
    )
    task: str = Field(
        min_length=1,
        max_length=300,
        description="本项子任务的简短目标标题。",
        examples=["整理季度财报关键指标"],
    )
    instruction: str = Field(
        min_length=1,
        max_length=MAX_CHILD_INPUT_CHARS,
        description="自包含执行简报：写明目标、背景、/input 或 /workspace 路径及交付要求。",
        examples=["读取 /input/report.pdf 并提取营收与利润指标。"],
    )
    deliverable: str | None = Field(default=None, max_length=500, description="期望交付格式或关键检查项。")
    enable_code_execution: bool = Field(default=True, description="临时子代理默认 true 继承主控代码沙箱；仅需纯文本检索时可显式设 false。")
    enable_subagent_delegation: bool = Field(
        default=False,
        description="可选；仅在任务监督树未达 max_delegation_depth 上限且显式授权时允许该临时子代理继续向下委派，默认 false。",
    )
    workspace_mode: AgentWorkspaceMode | None = Field(
        default=None,
        description=(
            "可选；工作区模式（isolated/readonly/shared）；分析型/无代码执行默认 readonly，"
            "生成型/写任务默认 isolated，仅显式共享写入时传 shared（协作空间禁止 shared），readonly 专职禁止提权。"
        ),
    )
    input_artifact_ids: list[str] | None = Field(
        default=None,
        description="可选；显式传递给该子代理挂载到 /input/ 的同租户/容器可见产物 ID 列表（支持上游子代理交付物直通）。",
    )
    output_schema: dict[str, Any] | None = Field(
        default=None,
        description="可选；要求该子代理返回符合该 JSON Schema 的结构化 JSON 输出。",
    )
    model_tier: ModelTier = Field(
        default="inherit",
        description="模型分档路由：inherit 继承默认、fast 优先轻量/摘要模型、balanced 优先均衡模型、reasoning 优先推理模型。",
    )
    plan_item_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="可选；显式绑定的父运行任务清单步骤 ID（对应 write_plan/read_plan 中的 id），用于稳定绑定子代理与交付物回流。",
        examples=["step-1", None],
    )

    @model_validator(mode="after")
    def _validate_target(self) -> DelegationTaskIn:
        if self.agent_id is None and not (self.role and self.role.strip()):
            raise ValueError("临时动态子代理（agent_id 为空）必须提供 role 角色名")
        if self.agent_id is not None and (self.role or self.system_prompt):
            raise ValueError("委派系统已建专职 Agent 时不需要提供 role 或 system_prompt")
        if self.plan_item_id is not None:
            cleaned_pid = self.plan_item_id.strip()
            self.plan_item_id = cleaned_pid or None
        return self


class DelegateToAgentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tasks: list[DelegationTaskIn] = Field(
        min_length=1,
        max_length=16,
        description="本波次并行委派的子任务列表（单波次硬上限与会话并发槽位 max_subagents_per_wave 对齐，默认最多 4 个；更多任务必须分波次推进并逐波验收）。",
    )
    background: bool = Field(default=False, description="默认 false 挂起等待子任务完成；true 立即返回句柄并在后台完成后反应式唤醒主控。")
    wait: Literal["all", "any"] = Field(
        default="all",
        description="同步等待条件（仅 background=False 生效）：all 等待全部完成（默认）；any 任一完成即返回，其余继续执行。",
    )


class AwaitSubagentsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_ids: list[str] | None = Field(default=None, description="可选；待等待子代理 run_id 列表，省略时等待当前会话活动子代理。")
    wait: Literal["all", "any"] = Field(default="all", description="等待条件：all 等待目标全部完成（默认）；any 任一完成即返回。")


class SendMessageToSubagentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str | None = Field(default=None, min_length=1, max_length=64, description="已结束子代理运行 ID（与 thread_id 二选一）。")
    thread_id: str | None = Field(default=None, min_length=1, max_length=64, description="同会话子代理线程 ID（支持跨主轮次续接记忆）。")
    message: str = Field(min_length=1, max_length=MAX_CHILD_INPUT_CHARS, description="发送给子代理的追问、补充约束或下一阶段指令。")
    background: bool = Field(default=False, description="默认 false 挂起等待子代理回复；true 后台异步执行并立即返回句柄。")
    input_artifact_ids: list[str] | None = Field(
        default=None,
        description="可选；随本条追问显式传递给该子代理挂载到 /input/ 的同租户/容器可见产物 ID 列表。",
    )

    @model_validator(mode="after")
    def _validate_selector(self) -> SendMessageToSubagentIn:
        if not (self.run_id and self.run_id.strip()) and not (self.thread_id and self.thread_id.strip()):
            raise ValueError("必须提供 run_id 或 thread_id 以定位目标子代理")
        return self


class CancelSubagentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(min_length=1, max_length=64, description="要取消的活动子代理运行 ID。")


@lru_cache(maxsize=32)
def _delegate_args_model(max_wave: int) -> type[DelegateToAgentIn]:
    limit = max(1, int(max_wave))
    return create_model(
        f"DelegateToAgentInMax{limit}",
        __base__=DelegateToAgentIn,
        tasks=(
            list[DelegationTaskIn],
            Field(
                min_length=1,
                max_length=limit,
                description=f"本波次并行委派的子任务列表（单次最多 {limit} 个，更多独立子任务请分波次推进并逐波验收）。",
            ),
        ),
    )


@dataclass(frozen=True, slots=True)
class SubagentToolDeps:
    """由 delegation.py 注入的运行时依赖集合，确保 subagent_tools.py 零反向导入且可独立单测。"""

    require_active_parent_run: Callable[..., Awaitable[tuple[AgentRun, Admin | None]]]
    load_valid_specialist: Callable[..., Awaitable[tuple[AgentConfig, dict[str, Any]]]]
    resolve_child_input_artifacts: Callable[..., Awaitable[tuple[list[Any], list[Any]]]]
    resolve_child_workspace_mode: Callable[..., str]
    append_readonly_workspace_note: Callable[[str], str]
    format_child_input: Callable[..., str]
    spawn_child_run: Callable[..., Awaitable[AgentRun]]
    link_subagent_runs_to_parent_task_list: Callable[
        [AsyncSession, AgentRun, Sequence[tuple[str, str | None, str] | tuple[str, str]]],
        Awaitable[None],
    ]
    same_run_container_clause: Callable[[AgentRun], Any]
    build_child_deliveries: Callable[..., Awaitable[list[dict[str, Any]]]]
    can_access_subagent: Callable[..., Awaitable[tuple[bool, str | None]]]
    latest_thread_subagent: Callable[..., Awaitable[AgentRun | None]]
    active_thread_run_id: Callable[[AsyncSession, str], Awaitable[str | None]]
    resolve_delegation_scope: Callable[..., Awaitable[tuple[list[dict[str, Any]], frozenset[int], tuple[int, ...], bool] | None]]
    build_delegation_prompt_fragment: Callable[..., str]
    evaluate_delegation_circuit_breaker: Callable[[AsyncSession, AgentRun], Awaitable[str | None]]
    register_wait_dependencies: Callable[[AsyncSession, str, Sequence[str]], Awaitable[list[str]]] | None = None


def build_circuit_open_response(reason: str) -> str:
    """构造会话级委派熔断开启时的结构化错误返回，明确指令主控停止重派并向用户汇报。"""
    return json.dumps(
        {
            "ok": False,
            "is_error": True,
            "circuit_open": True,
            "error": reason,
            "directive": DELEGATION_CIRCUIT_BREAKER_DIRECTIVE,
        },
        ensure_ascii=False,
    )


def _is_infra_or_cancelled_entry(entry: Mapping[str, Any]) -> bool:
    state = str(entry.get("state") or "")
    if state == RunState.CANCELLED:
        return True
    failure_code = str(entry.get("failure_code") or "")
    return state in (RunState.FAILED, RunState.TIMED_OUT) and failure_code in INFRASTRUCTURE_FAILURE_CODES


def _analyze_delivery_circuit_signals(results: Sequence[Mapping[str, Any]]) -> tuple[bool, bool]:
    """返回 (has_infra_or_cancelled, all_failed_or_cancelled)。"""
    has_infra_or_cancelled = any(_is_infra_or_cancelled_entry(item) for item in results)
    all_failed_or_cancelled = bool(results) and all(str(item.get("state") or "") != RunState.COMPLETED for item in results)
    return has_infra_or_cancelled, all_failed_or_cancelled


def resolve_tool_context_delegation_limits(
    ctx: ToolContext,
    *,
    policy_facts: ToolPolicyFacts | None = None,
    explicit_max_depth: int | None = None,
) -> DelegationLimits:
    """从 ToolContext（含运行设置、策略事实快照与 AuthorizedInvocation.capability）单源计算强类型 DelegationLimits。"""
    run_cfg = (
        ctx.settings.run
        if getattr(ctx, "settings", None) is not None and ctx.settings.run is not None
        else RunRuntimeSettings()
    )
    auth_inv = getattr(ctx.runtime, "authorized_invocation", None) if getattr(ctx, "runtime", None) is not None else None
    auth_cap = auth_inv.capability if auth_inv is not None else None
    return resolve_delegation_limits(
        max_delegation_depth=run_cfg.max_delegation_depth,
        max_subagents_per_turn=run_cfg.max_subagents_per_turn,
        max_subagents_per_session_window=run_cfg.max_subagents_per_session_window,
        policy_facts=policy_facts,
        authorized_capability=auth_cap,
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
    """校验单主轮与单人类轮次会话窗口累计子代理派生配额（直接消费强类型 DelegationLimits），超限时以 ModelRetry 拦截入队。"""
    effective_run = run_settings if run_settings is not None else RunRuntimeSettings()
    limits = (
        delegation_limits
        if delegation_limits is not None
        else resolve_delegation_limits(
            max_delegation_depth=effective_run.max_delegation_depth,
            max_subagents_per_turn=effective_run.max_subagents_per_turn,
            max_subagents_per_session_window=effective_run.max_subagents_per_session_window,
        )
    )
    if limits.explicit_zero_budget or limits.max_children_per_window <= 0 or limits.max_children_per_run <= 0:
        raise ModelRetry(
            "当前授权能力约束限制子代理预算为 0（max_subagent_budget=0），禁止派生任何子代理。"
            "请勿继续委派，直接基于已有信息完成回复。"
        )
    max_per_turn = limits.max_children_per_run
    max_per_window = limits.max_children_per_window

    turn_spawned = int(
        await db.scalar(
            select(func.count())
            .select_from(AgentRun)
            .where(
                AgentRun.parent_run_id == parent.id,
                AgentRun.is_deleted == 0,
            )
        )
        or 0
    )
    if turn_spawned + requested_count > max_per_turn:
        raise ModelRetry(
            f"本轮主运行累计派生子代理数量已达上限（已派生 {turn_spawned}，本次请求 {requested_count}，上限 {max_per_turn}）。"
            "请勿继续派生新子代理，直接汇总已有成果向用户汇报。"
        )

    scope = same_container_clause(parent)
    window_since = await db.scalar(
        select(func.max(AgentRun.create_time)).where(
            scope,
            AgentRun.parent_run_id.is_(None),
            AgentRun.trigger_source == RunTriggerSource.USER.value,
            AgentRun.is_deleted == 0,
        )
    )
    if window_since is None:
        window_since = parent.create_time

    window_conds = [
        scope,
        AgentRun.parent_run_id.is_not(None),
        AgentRun.is_deleted == 0,
    ]
    if window_since is not None:
        window_conds.append(AgentRun.create_time >= window_since)
    window_spawned = int(await db.scalar(select(func.count()).select_from(AgentRun).where(*window_conds)) or 0)
    if window_spawned + requested_count > max_per_window:
        raise ModelRetry(
            f"当前用户轮次窗口内同会话累计派生子代理数量已达上限（已派生 {window_spawned}，本次请求 {requested_count}，上限 {max_per_window}）。"
            "请勿继续派生新子代理，直接汇总已有成果向用户汇报。"
        )

    # 容器级未终态在途（in-flight）子运行硬上限：覆盖 session_id 与 delivery_target_session_id（无 session_id 按 space_id），追问绝不清零配额
    in_flight_limit = max(1, min(max_per_turn, max_per_window))
    if parent.session_id is not None:
        in_flight_scope: Any = or_(
            AgentRun.session_id == parent.session_id,
            AgentRun.delivery_target_session_id == parent.session_id,
        )
    elif parent.space_id is not None:
        in_flight_scope = AgentRun.space_id == parent.space_id
    else:
        in_flight_scope = AgentRun.parent_run_id == parent.id
    in_flight_count = int(
        await db.scalar(
            select(func.count())
            .select_from(AgentRun)
            .where(
                in_flight_scope,
                AgentRun.parent_run_id.is_not(None),
                AgentRun.is_deleted == 0,
                AgentRun.state.not_in(TERMINAL_STATES),
            )
        )
        or 0
    )
    if in_flight_count + requested_count > in_flight_limit:
        raise ModelRetry(
            f"当前容器未终态在途子代理数量已达硬上限（在途 {in_flight_count}，本次请求 {requested_count}，上限 {in_flight_limit}）。"
            "追问不会清零在途配额，请先等待或取消既有子代理完成后再派生。"
        )


def _record_deferred_delegation_receipt(
    ctx: ToolContext,
    child_run_ids: Sequence[str],
    *,
    tool_name: str | None = None,
) -> dict[str, Any]:
    """在同步委派抛 CallDeferred 前向工具执行运行时登记已落库的派生子运行回执，防止台账被误标 FAILED + NOT_SENT。"""
    receipt: dict[str, Any] = {
        "kind": "delegation",
        "child_run_ids": list(child_run_ids),
    }
    if tool_name:
        receipt["tool_name"] = tool_name
    recorder = getattr(ctx.runtime, "record_deferred_side_effect_receipt", None)
    if callable(recorder):
        recorder(receipt)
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
    """构造外部 DELEGATION 挂起异常，将当前主运行零资源让出等待子代理结果。"""
    payload: dict[str, Any] = {"child_run_ids": child_run_ids, "wait_mode": wait_mode, "tool_call_id": tool_call_id}
    if tool_name:
        payload["tool_name"] = tool_name
    if map_config is not None:
        payload["map_config"] = dict(map_config)
    metadata: dict[str, Any] = {"interrupt_kind": InterruptKind.DELEGATION.value, "payload": payload}
    if side_effect_receipt is not None:
        metadata["side_effect_receipt"] = dict(side_effect_receipt)
    return CallDeferred(metadata=metadata, kind="external")


def extract_json_value(raw_text: str) -> tuple[Any, str | None]:
    """从子代理文本回复中容错提取合法 JSON 值（支持 Markdown 代码块与首尾括号切片）。"""
    text_val = (raw_text or "").strip()
    if not text_val:
        return None, "子代理返回内容为空"
    candidates = [text_val]
    for match in _JSON_FENCE_RE.finditer(text_val):
        block = match.group(1).strip()
        if block:
            candidates.insert(0, block)
    for cand in candidates:
        try:
            return json.loads(cand), None
        except json.JSONDecodeError:
            continue
    start_obj, end_obj = text_val.find("{"), text_val.rfind("}")
    if 0 <= start_obj < end_obj:
        try:
            return json.loads(text_val[start_obj : end_obj + 1]), None
        except json.JSONDecodeError:
            pass
    start_arr, end_arr = text_val.find("["), text_val.rfind("]")
    if 0 <= start_arr < end_arr:
        try:
            return json.loads(text_val[start_arr : end_arr + 1]), None
        except json.JSONDecodeError:
            pass
    return None, "无法从子代理输出中解析合法 JSON"


def validate_against_schema(value: Any, schema: Mapping[str, Any] | None) -> tuple[bool, str | None]:
    """按 Draft 2020-12 / JSON Schema 校验解析后的结构化数据。"""
    if schema is None:
        return True, None
    try:
        jsonschema.validate(instance=value, schema=dict(schema))
        return True, None
    except jsonschema.ValidationError as exc:
        return False, str(exc.message)[:300]
    except jsonschema.SchemaError as exc:
        return False, f"无效的 output_schema：{exc.message}"[:300]


def format_delegation_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    """将 DELEGATION 中断恢复载荷格式化为工具返回 JSON 字符串。"""
    if not isinstance(results := resolution.get("results"), list):
        return json.dumps(resolution, ensure_ascii=False)
    has_infra_or_cancel, all_failed_or_cancelled = _analyze_delivery_circuit_signals(results)
    circuit_tripped = bool(resolution.get("circuit_breaker_tripped")) or has_infra_or_cancel
    wait_mode = str(resolution.get("wait_mode") or payload.get("wait_mode") or "all")
    pending = list(resolution.get("pending_run_ids") or ())
    waiting_human = resolution.get("waiting_human_subagents")
    if isinstance(waiting_human, list) and waiting_human:
        body: dict[str, Any] = {
            "wait": wait_mode,
            "escalated_for_human_approval": True,
            "results": results,
            "pending_run_ids": pending,
            "waiting_human_subagents": waiting_human,
            "notice": (
                "部分或全部未完成子代理当前正等待用户人工审批或提问回复，已自动唤醒主控。"
                "请先向用户交付已完成分支的成果，并明确列出待人工审批/确认的子代理清单与中断 ID。"
            ),
        }
        if circuit_tripped:
            body["is_error"] = bool(resolution.get("is_error", all_failed_or_cancelled))
            body["circuit_breaker_tripped"] = True
            body["directive"] = DELEGATION_CIRCUIT_BREAKER_DIRECTIVE
        return json.dumps(body, ensure_ascii=False)
    if circuit_tripped:
        return json.dumps(
            {
                "wait": wait_mode,
                "results": results,
                "pending_run_ids": pending,
                "is_error": bool(resolution.get("is_error", all_failed_or_cancelled)),
                "circuit_breaker_tripped": True,
                "directive": DELEGATION_CIRCUIT_BREAKER_DIRECTIVE,
            },
            ensure_ascii=False,
        )
    if wait_mode == "any" or pending or payload.get("tool_name") == AWAIT_SUBAGENTS_TOOL:
        return json.dumps({"wait": wait_mode, "results": results, "pending_run_ids": pending}, ensure_ascii=False)
    return json.dumps(results, ensure_ascii=False)


def build_delegation_tool(
    context: ToolContext,
    *,
    deps: SubagentToolDeps,
    allowed_agent_ids: frozenset[int] | None,
    allow_ad_hoc: bool,
) -> Tool[Any]:
    async def delegate_to_agent(ctx: ToolContext, args: dict[str, Any]) -> str:
        tasks: list[DelegationTaskIn] = args["tasks"]
        background: bool = args["background"]
        wait_mode: str = str(args.get("wait") or "all")
        seed = ctx.runtime.tool_call_id or json.dumps(
            {"background": background, "wait": wait_mode, "tasks": [t.model_dump(mode="json") for t in tasks]},
            sort_keys=True,
        )
        request_keys = [f"sub:{ctx.run_id}:{sha256(seed.encode('utf-8')).hexdigest()[:24]}:{i}" for i in range(len(tasks))]
        dispatched: list[AgentRun] = []
        signals = PostCommitSignals()
        created_new = False
        bump_session_id: str | None = None
        bump_project_id: str | None = None
        circuit_reason: str | None = None

        async with ctx.sessions.begin() as db:
            if existing := list(await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == ctx.run_id, AgentRun.request_key.in_(request_keys)))):
                by_key = {item.request_key: item for item in existing}
                dispatched = [by_key[k] for k in request_keys if k in by_key]
            else:
                limits = resolve_tool_context_delegation_limits(ctx)
                parent, actor = await deps.require_active_parent_run(
                    db,
                    ctx,
                    lock=True,
                    check_actor=True,
                    effective_max_depth=limits.max_depth,
                    error_detail="当前主运行已失效或不允许继续委派",
                )
                assert actor is not None
                circuit_reason = await deps.evaluate_delegation_circuit_breaker(db, parent)
                if circuit_reason is not None:
                    signals = pop_post_commit_signals(db)
                else:
                    max_wave = max(1, int(ctx.settings.run.max_subagents_per_wave))
                    if len(tasks) > max_wave:
                        raise ModelRetry(
                            f"单次 delegate_to_agent 最多派发 {max_wave} 个子任务（本次传入 {len(tasks)} 个）。"
                            f"请拆分为不超过 {max_wave} 个子任务的波次逐波推进并验收。"
                        )
                    await _enforce_subagent_quotas(
                        db,
                        parent,
                        requested_count=len(tasks),
                        run_settings=ctx.settings.run,
                        same_container_clause=deps.same_run_container_clause,
                        delegation_limits=limits,
                    )
                    bump_session_id, bump_project_id = parent.session_id, parent.project_id
                    req_ids = {t.agent_id for t in tasks if t.agent_id is not None}
                    if any(t.agent_id is None for t in tasks) and not allow_ad_hoc:
                        raise ModelRetry("当前轮次禁止派生临时动态子代理")
                    if allowed_agent_ids is not None and (invalid := req_ids - allowed_agent_ids):
                        raise ModelRetry(f"存在未授权或不在本轮范围内的专职 Agent ID：{sorted(invalid)}")
                    if parent.agent_id is not None and parent.agent_id in req_ids:
                        raise ModelRetry("不能将任务委派给当前正在执行的 Agent 自身")
                    agents: dict[int, AgentConfig] = {}
                    cards: dict[int, dict[str, Any]] = {}
                    for aid in sorted(req_ids):
                        agents[aid], cards[aid] = await deps.load_valid_specialist(
                            db,
                            aid,
                            actor.id,
                            skip_invoke_check=(parent.space_id is not None),
                        )
                    if parent.space_id is not None and any(t.workspace_mode == AgentWorkspaceMode.SHARED for t in tasks):
                        raise ModelRetry("协作空间内的子代理不允许使用 shared 共享工作区，请使用 isolated 或 readonly")
                    exec_mode = RunExecutionMode.BACKGROUND.value if background else RunExecutionMode.SYNC.value
                    is_space = parent.space_id is not None
                    parent_msg, atts = await load_run_user_message_and_attachments(db, parent.id)
                    user_msg = parent_msg.content if parent_msg is not None else ""
                    art_ids, ctx_ids = [a.artifact_id for a in atts], {a.artifact_id for a in atts if a.included_in_context}
                    try:
                        loaded_arts = (
                            await load_accessible_artifacts_by_ids(db, actor.id, art_ids)
                            if (art_ids and parent.space_id is not None)
                            else (await uploaded_artifacts(db, actor.id, art_ids) if art_ids else [])
                        )
                    except (CustomException, ArtifactError) as exc:
                        raise ModelRetry(str(exc.detail if isinstance(exc, CustomException) else exc)) from None

                    tier_model_cache: dict[tuple[int, str, int | None, str | None, bool], tuple[Any, str | None]] = {}
                    for idx, item in enumerate(tasks):
                        try:
                            child_arts, passed_extra = await deps.resolve_child_input_artifacts(
                                db,
                                parent=parent,
                                actor_id=actor.id,
                                explicit_ids=item.input_artifact_ids,
                                base_artifacts=loaded_arts,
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
                                    is_specialist=False,
                                    requested_mode=item.workspace_mode,
                                    enable_code_execution=item.enable_code_execution,
                                    is_space=is_space,
                                )
                                caps = [
                                    c
                                    for c in (parent.agent_builtin_capabilities or ())
                                    if (item.enable_subagent_delegation or c != BuiltinCapability.SUBAGENT_DELEGATION.value)
                                    and (item.enable_code_execution or c != BuiltinCapability.CODE_EXECUTION.value)
                                ]
                                prompt = f"你的角色：{item.role.strip()}\n\n{(item.system_prompt or '').strip() or AD_HOC_SUBAGENT_DEFAULT_PROMPT}"
                                prompt = deps.append_readonly_workspace_note(prompt) if mode == AgentWorkspaceMode.READONLY.value else prompt
                                sp_kw = dict(source_run=parent, adhoc_prompt=prompt, adhoc_caps=caps, display_name=item.role.strip())
                            child = await deps.spawn_child_run(
                                db,
                                parent=parent,
                                actor_id=actor.id,
                                actor_name=actor.username,
                                text_input=deps.format_child_input(item, user_msg, passed_artifacts=passed_extra),
                                request_key=request_keys[idx],
                                workspace_mode=mode,
                                trigger_source=RunTriggerSource.DELEGATION.value,
                                execution_mode=exec_mode,
                                thread_id=None,
                                artifacts=child_arts,
                                context_ids=ctx_ids,
                                require_mcp_approval=None,
                                mcp_settings=ctx.settings.mcp,
                                run_settings=ctx.settings.run,
                                model_tier=item.model_tier,
                                tier_model_cache=tier_model_cache,
                                max_delegation_depth_override=limits.max_depth,
                                **sp_kw,
                            )
                        except (ValueError, RunConflictError, CustomException) as exc:
                            raise ModelRetry(f"创建子代理任务失败：{exc.detail if isinstance(exc, CustomException) else exc}") from None
                        queue_run_notification(db, child.id)
                        dispatched.append(child)
                    await deps.link_subagent_runs_to_parent_task_list(
                        db,
                        parent,
                        [
                            (child.id, item.plan_item_id, item.task or child.display_name or "")
                            for child, item in zip(dispatched, tasks, strict=False)
                        ],
                    )
                    if not background and deps.register_wait_dependencies is not None:
                        try:
                            await deps.register_wait_dependencies(db, parent.id, [c.id for c in dispatched])
                        except ValueError as exc:
                            raise ModelRetry(str(exc)) from None
                    queue_worker_wakeup(db, "subagent_queued")
                    created_new = True
                    signals = pop_post_commit_signals(db)
            if not created_new and circuit_reason is None:
                signals = pop_post_commit_signals(db)

        if circuit_reason is not None:
            return build_circuit_open_response(circuit_reason)
        if created_new:
            await bump_blackboard_revision(
                session_id=bump_session_id,
                project_id=bump_project_id,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
            if signals:
                await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=ctx.settings.run.redis_enabled)
        if background:
            items = [
                {
                    "run_id": c.id,
                    "thread_id": c.thread_id,
                    "task": c.display_name,
                    "state": c.state,
                    "workspace_mode": c.workspace_mode,
                    "execution_mode": c.execution_mode,
                }
                for c in dispatched
            ]
            return json.dumps({"background": True, "dispatched": items}, ensure_ascii=False)
        child_ids = [c.id for c in dispatched]
        receipt = _record_deferred_delegation_receipt(ctx, child_ids, tool_name=DELEGATE_TO_AGENT_TOOL)
        raise defer_delegation(child_ids, wait_mode, ctx.runtime.tool_call_id, side_effect_receipt=receipt)

    max_wave = max(1, int(context.settings.run.max_subagents_per_wave))
    desc = (
        f"委派一个或多个子代理并行执行独立子任务（专职 agent_id 或临时子代理；单次最多 {max_wave} 个；"
        "agent_id / role / task / instruction / plan_item_id / input_artifact_ids / output_schema / model_tier 均属于 tasks[i] 字段，禁止放顶层）。"
        "纯分析/无代码执行默认 readonly，启用代码执行/写任务默认 isolated，仅个人/项目会话显式请求协作共享写入时传 shared（协作空间禁止 shared）；"
        "支持 wait='all'|'any' 与 background=True 后台反应式唤醒。"
    )
    return make_native_tool(
        name=DELEGATE_TO_AGENT_TOOL,
        description=desc,
        handler=delegate_to_agent,
        args_model=_delegate_args_model(max_wave),
        base_context=context,
    )


def build_await_subagents_tool(context: ToolContext, *, deps: SubagentToolDeps) -> Tool[Any]:
    async def await_subagents(ctx: ToolContext, args: dict[str, Any]) -> str:
        run_ids, wait = args["run_ids"], args["wait"]
        target_ids: list[str] = []
        immediate: dict[str, Any] | None = None
        async with ctx.sessions.begin() as db:
            current = await db.get(AgentRun, ctx.run_id)
            if current is None:
                raise ModelRetry("当前主运行不存在")
            scope = deps.same_run_container_clause(current)
            is_nested = current.parent_run_id is not None
            if run_ids is not None:
                if not (cleaned := list(dict.fromkeys(s.strip() for s in run_ids if isinstance(s, str) and s.strip()))):
                    raise ModelRetry("run_ids 不能为空列表；若要等待全部未完成子代理，请省略 run_ids 或传 null")
                child_filter = AgentRun.parent_run_id == current.id if is_nested else AgentRun.parent_run_id.is_not(None)
                q = select(AgentRun).where(
                    AgentRun.id.in_(cleaned),
                    scope,
                    child_filter,
                    AgentRun.is_deleted == 0,
                )
                by_id = {item.id: item for item in (await db.scalars(q)).all()}
                if missing := [cid for cid in cleaned if cid not in by_id]:
                    raise ModelRetry(f"未找到可等待的子代理运行：{', '.join(missing)}")
                target_ids = cleaned
            else:
                child_filter = AgentRun.parent_run_id == current.id if is_nested else AgentRun.parent_run_id.is_not(None)
                q_active = (
                    select(AgentRun)
                    .where(
                        scope,
                        child_filter,
                        AgentRun.state.not_in(TERMINAL_STATES),
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time, AgentRun.id)
                )
                q_own = (
                    select(AgentRun)
                    .where(
                        AgentRun.parent_run_id == current.id,
                        AgentRun.is_deleted == 0,
                    )
                    .order_by(AgentRun.create_time, AgentRun.id)
                )
                chosen = list((await db.scalars(q_active)).all()) or list((await db.scalars(q_own)).all())
                if not chosen:
                    return json.dumps({"wait": wait, "results": [], "pending_run_ids": [], "message": "当前会话暂无子代理任务"}, ensure_ascii=False)
                by_id, target_ids = {item.id: item for item in chosen}, [item.id for item in chosen]
            terminal_ids = [cid for cid in target_ids if by_id[cid].state in TERMINAL_STATES]
            pending_ids = [cid for cid in target_ids if by_id[cid].state not in TERMINAL_STATES]
            if bool(terminal_ids) if wait == "any" else not pending_ids:
                results = await deps.build_child_deliveries(db, terminal_ids, by_id, artifact_settings=ctx.settings.artifact)
                immediate = {"wait": wait, "results": results, "pending_run_ids": pending_ids}
                has_infra_or_cancel, all_failed_or_cancelled = _analyze_delivery_circuit_signals(results)
                if has_infra_or_cancel:
                    immediate["is_error"] = all_failed_or_cancelled
                    immediate["circuit_breaker_tripped"] = True
                    immediate["directive"] = DELEGATION_CIRCUIT_BREAKER_DIRECTIVE
            elif deps.register_wait_dependencies is not None:
                try:
                    await deps.register_wait_dependencies(db, current.id, target_ids)
                except ValueError as exc:
                    raise ModelRetry(str(exc)) from None
        if immediate is not None:
            return json.dumps(immediate, ensure_ascii=False)
        raise defer_delegation(target_ids, wait, ctx.runtime.tool_call_id, tool_name=AWAIT_SUBAGENTS_TOOL)

    desc = "等待一个或多个后台/并发子代理完成并返回交付结果；若已满足等待条件立即返回，支持 wait='all' 或 'any'。"
    return make_native_tool(name=AWAIT_SUBAGENTS_TOOL, description=desc, handler=await_subagents, args_model=AwaitSubagentsIn, base_context=context)


def build_send_message_to_subagent_tool(context: ToolContext, *, deps: SubagentToolDeps) -> Tool[Any]:
    async def send_message_to_subagent(ctx: ToolContext, args: dict[str, Any]) -> str:
        target_run_id, target_tid = (args["run_id"] or "").strip(), (args["thread_id"] or "").strip()
        cleaned_msg, background = str(args["message"] or "").strip(), bool(args["background"])
        explicit_artifact_ids: list[str] | None = args.get("input_artifact_ids")
        if (not target_run_id and not target_tid) or not cleaned_msg:
            raise ModelRetry("必须提供 run_id 或 thread_id，且 message 不能为空")
        seed = ctx.runtime.tool_call_id or f"{target_tid or target_run_id}:{background}:{cleaned_msg}:{explicit_artifact_ids or []}"
        request_key = f"submsg:{ctx.run_id}:{sha256(seed.encode('utf-8')).hexdigest()[:24]}"
        followup: AgentRun | None = None
        previous_run_id = target_run_id
        created_new = False
        signals = PostCommitSignals()
        bump_session_id: str | None = None
        bump_project_id: str | None = None
        circuit_reason: str | None = None

        async with ctx.sessions.begin() as db:
            if (existing := await db.scalar(select(AgentRun).where(AgentRun.parent_run_id == ctx.run_id, AgentRun.request_key == request_key))) is not None:
                followup = existing
            else:
                limits = resolve_tool_context_delegation_limits(ctx)
                parent, actor = await deps.require_active_parent_run(
                    db,
                    ctx,
                    lock=True,
                    check_actor=True,
                    effective_max_depth=limits.max_depth,
                    error_detail="当前主运行已失效或不允许续接子代理",
                )
                assert actor is not None
                circuit_reason = await deps.evaluate_delegation_circuit_breaker(db, parent)
                if circuit_reason is None:
                    if getattr(ctx.runtime, "authorized_invocation", None) is not None:
                        await _enforce_subagent_quotas(
                            db,
                            parent,
                            requested_count=1,
                            run_settings=ctx.settings.run,
                            same_container_clause=deps.same_run_container_clause,
                            delegation_limits=limits,
                        )
                    bump_session_id, bump_project_id = parent.session_id, parent.project_id
                    if not target_tid:
                        s = await db.get(AgentRun, target_run_id)
                        if (
                            s is None
                            or s.is_deleted != 0
                            or s.session_id != parent.session_id
                            or s.space_id != parent.space_id
                            or s.parent_run_id is None
                        ):
                            raise ModelRetry("未找到可续接对话的子代理运行")
                        allowed, reason = await deps.can_access_subagent(db, s, actor.id)
                        if not allowed:
                            raise ModelRetry(reason or "无权访问该子代理运行")
                        target_tid = s.thread_id
                    target = await deps.latest_thread_subagent(db, parent.session_id, target_tid, space_id=parent.space_id)
                    if target is None:
                        raise ModelRetry("未找到可续接对话的子代理线程")
                    target_allowed, target_reason = await deps.can_access_subagent(db, target, actor.id)
                    if not target_allowed:
                        raise ModelRetry(target_reason or "无权续接该子代理线程")
                    previous_run_id = target.id
                    if target.state not in TERMINAL_STATES:
                        raise ModelRetry("目标子代理尚未结束，请先使用 await_subagents 等待完成后再发送追问")
                    if active_id := await deps.active_thread_run_id(db, target.thread_id):
                        raise ModelRetry(f"该子代理线程仍有未结束的运行 #{active_id[:8]}")
                    exec_mode = RunExecutionMode.BACKGROUND.value if background else RunExecutionMode.SYNC.value
                    followup_arts, passed_extra = await deps.resolve_child_input_artifacts(
                        db,
                        parent=parent,
                        actor_id=actor.id,
                        explicit_ids=explicit_artifact_ids,
                    )
                    effective_msg = cleaned_msg
                    if passed_extra:
                        names = "、".join(f"/input/{getattr(a, 'filename', 'file')} (artifact_id={getattr(a, 'id', '')})" for a in passed_extra)
                        effective_msg = f"附加直通输入产物：{names}\n\n{cleaned_msg}"
                    if len(effective_msg) > MAX_CHILD_INPUT_CHARS:
                        raise ModelRetry(
                            f"发送给子代理的追问指令长度（{len(effective_msg)} 字符）超过上限（{MAX_CHILD_INPUT_CHARS} 字符），拒绝静默截断"
                        )
                    try:
                        sp = (
                            (await deps.load_valid_specialist(db, target.agent_id, actor.id, skip_invoke_check=(parent.space_id is not None)))[0]
                            if target.agent_id is not None
                            else None
                        )
                        followup = await deps.spawn_child_run(
                            db,
                            parent=parent,
                            actor_id=actor.id,
                            actor_name=actor.username,
                            specialist=sp,
                            source_run=target,
                            text_input=effective_msg,
                            request_key=request_key,
                            display_name=target.display_name or (sp.name if sp else "临时子代理"),
                            workspace_mode=target.workspace_mode,
                            trigger_source=RunTriggerSource.DELEGATION.value,
                            execution_mode=exec_mode,
                            thread_id=target.thread_id,
                            artifacts=followup_arts,
                            context_ids=set(),
                            require_mcp_approval=None,
                            mcp_settings=ctx.settings.mcp,
                            run_settings=ctx.settings.run,
                            max_delegation_depth_override=limits.max_depth,
                        )
                    except (ValueError, RunConflictError, CustomException) as exc:
                        raise ModelRetry(f"续接子代理对话失败：{exc.detail if isinstance(exc, CustomException) else exc}") from None
                    queue_run_notification(db, followup.id)
                    queue_worker_wakeup(db, "subagent_followup_queued")
                    created_new = True
            signals = pop_post_commit_signals(db)
        if circuit_reason is not None:
            return build_circuit_open_response(circuit_reason)
        assert followup is not None
        if created_new:
            await bump_blackboard_revision(
                session_id=bump_session_id,
                project_id=bump_project_id,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
            if signals:
                await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=ctx.settings.run.redis_enabled)
        if background:
            return json.dumps(
                {
                    "background": True,
                    "run_id": followup.id,
                    "thread_id": followup.thread_id,
                    "previous_run_id": previous_run_id,
                    "state": followup.state,
                    "workspace_mode": followup.workspace_mode,
                    "execution_mode": followup.execution_mode,
                },
                ensure_ascii=False,
            )
        receipt = _record_deferred_delegation_receipt(ctx, [followup.id], tool_name=SEND_MESSAGE_TO_SUBAGENT_TOOL)
        raise defer_delegation([followup.id], "all", ctx.runtime.tool_call_id, side_effect_receipt=receipt)

    desc = "向同会话已结束子代理发送追问或下一阶段指令（传 thread_id 或 run_id，可附带 input_artifact_ids 挂载产物），复用其记忆与隔离工作区。"
    return make_native_tool(
        name=SEND_MESSAGE_TO_SUBAGENT_TOOL,
        description=desc,
        handler=send_message_to_subagent,
        args_model=SendMessageToSubagentIn,
        base_context=context,
    )


def build_cancel_subagent_tool(context: ToolContext, *, deps: SubagentToolDeps) -> Tool[Any]:
    async def cancel_subagent(ctx: ToolContext, args: dict[str, Any]) -> str:
        if not (target_id := str(args["run_id"] or "").strip()):
            raise ModelRetry("run_id 不能为空")
        signals = PostCommitSignals()
        bump_session_id: str | None = None
        bump_project_id: str | None = None
        cancelled_any = False
        async with ctx.sessions.begin() as db:
            current, _ = await deps.require_active_parent_run(
                db,
                ctx,
                require_delegation_depth=False,
                error_detail="当前主运行已失效",
            )
            bump_session_id, bump_project_id = current.session_id, current.project_id
            t = await db.get(AgentRun, target_id)
            if (
                t is None
                or t.is_deleted != 0
                or t.session_id != current.session_id
                or t.space_id != current.space_id
                or t.parent_run_id is None
                or (current.parent_run_id is not None and t.parent_run_id != current.id)
            ):
                raise ModelRetry("未找到可取消的子代理运行")
            actor_id = int(current.triggered_by_user_id or current.owner_id)
            allowed, reason = await deps.can_access_subagent(db, t, actor_id, require_cancel=True)
            if not allowed:
                raise ModelRetry(reason or "当前用户无权取消该子代理任务")
            if t.state in TERMINAL_STATES:
                payload = {"run_id": t.id, "state": t.state, "cancelled": t.state == RunState.CANCELLED, "already_terminal": True}
            else:
                try:
                    updated = await request_cancel(db, t.id, actor_id)
                except (PermissionError, RunNotFoundError, RunConflictError) as exc:
                    raise ModelRetry(str(exc)) from None
                latest_state_event = await db.scalar(
                    select(AgentRunEvent)
                    .where(
                        AgentRunEvent.run_id == updated.id,
                        AgentRunEvent.event_type == RunEventType.STATE,
                    )
                    .order_by(AgentRunEvent.sequence.desc())
                    .limit(1)
                )
                if latest_state_event is not None:
                    merged_details = dict(latest_state_event.details or {})
                    merged_details["cancelled_by"] = "parent_tool"
                    merged_details["cancelled_by_run_id"] = current.id
                    latest_state_event.details = merged_details
                    await db.flush()
                queue_run_notification(db, updated.id, terminal=(updated.state in TERMINAL_STATES))
                cancelled_any = True
                payload = {"run_id": updated.id, "state": updated.state, "cancelled": True, "already_terminal": False}
            signals = pop_post_commit_signals(db)
        if cancelled_any:
            await bump_blackboard_revision(
                session_id=bump_session_id,
                project_id=bump_project_id,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
        if signals:
            await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=ctx.settings.run.redis_enabled)
        return json.dumps(payload, ensure_ascii=False)

    desc = "取消同会话中指定 run_id 的活动子代理任务（含跨轮次后台子代理）。"
    return make_native_tool(name=CANCEL_SUBAGENT_TOOL, description=desc, handler=cancel_subagent, args_model=CancelSubagentIn, base_context=context)


def _cat(n: str, d: str, desc: str) -> ToolCatalogEntry:
    return ToolCatalogEntry(n, d, desc, "capability", BuiltinCapability.SUBAGENT_DELEGATION.value, "delegation")


DELEGATE_ENTRY = _cat(DELEGATE_TO_AGENT_TOOL, "委派子代理", "委派专职 Agent 或临时子代理并行执行独立子任务（支持产物直通、模型分档与 wait='any'）。")
AWAIT_ENTRY = _cat(AWAIT_SUBAGENTS_TOOL, "等待子代理结果", "等待或立即回收后台/并发子代理结果，支持 wait='all' 与 'any'。")
SEND_ENTRY = _cat(SEND_MESSAGE_TO_SUBAGENT_TOOL, "续接子代理对话", "向已结束的子代理发送追问或下一阶段指令（支持挂载新产物），复用其记忆与工作区。")
CANCEL_ENTRY = _cat(CANCEL_SUBAGENT_TOOL, "取消子代理任务", "主动取消同会话中指定 run_id 的活动子代理。")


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
    """交互式子代理委派工具源（支持注入 SubagentToolDeps 独立测试）。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (DELEGATE_ENTRY, AWAIT_ENTRY, SEND_ENTRY, CANCEL_ENTRY)

    def __init__(self, deps: SubagentToolDeps) -> None:
        self._deps = deps

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: Any) -> Sequence[ToolSpec]:
        resolved = await self._deps.resolve_delegation_scope(db, run, context=context)
        if resolved is None:
            return ()
        roster, allowed_ids, mentioned, allow_ad_hoc = resolved
        mentioned_set = set(mentioned)
        candidates = [
            i
            for i in roster
            if i["id"] in mentioned_set
            or (i.get("delegation_card") or {}).get("delegation_mode", AgentDelegationMode.AUTO_ROUTABLE.value) != AgentDelegationMode.EXPLICIT_ONLY.value
        ]
        prompt_roster = list(candidates[:ROSTER_PROMPT_LIMIT])
        seen = {i["id"] for i in prompt_roster}
        prompt_roster.extend(i for i in candidates if i["id"] in mentioned_set and i["id"] not in seen)
        context_settings = getattr(context, "settings", None)
        run_settings: RunRuntimeSettings = (
            context_settings.run if context_settings is not None and context_settings.run is not None else RunRuntimeSettings()
        )
        max_wave_size = max(1, int(run_settings.max_subagents_per_wave))
        frag = self._deps.build_delegation_prompt_fragment(
            prompt_roster,
            allow_ad_hoc=allow_ad_hoc,
            mentioned_agent_ids=mentioned,
            max_wave_size=max_wave_size,
        )
        deps = self._deps
        policy_facts = getattr(context, "policy_facts", None)
        access_tier = getattr(context, "access_tier", None)
        return (
            make_delegation_spec(
                run.id,
                DELEGATE_ENTRY,
                lambda tc: build_delegation_tool(tc, deps=deps, allowed_agent_ids=allowed_ids, allow_ad_hoc=allow_ad_hoc),
                run=run,
                facts=policy_facts,
                access_tier=access_tier,
                effect=ToolEffect.WRITE,
                prompt_fragment=frag,
                action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
            ),
            make_delegation_spec(
                run.id,
                AWAIT_ENTRY,
                lambda tc: build_await_subagents_tool(tc, deps=deps),
                run=run,
                facts=policy_facts,
                access_tier=access_tier,
                effect=ToolEffect.READ,
            ),
            make_delegation_spec(
                run.id,
                SEND_ENTRY,
                lambda tc: build_send_message_to_subagent_tool(tc, deps=deps),
                run=run,
                facts=policy_facts,
                access_tier=access_tier,
                effect=ToolEffect.WRITE,
                action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
            ),
            make_delegation_spec(
                run.id,
                CANCEL_ENTRY,
                lambda tc: build_cancel_subagent_tool(tc, deps=deps),
                run=run,
                facts=policy_facts,
                access_tier=access_tier,
                effect=ToolEffect.WRITE,
                exclusive_scope=None,
            ),
        )


# ── 工作区后台任务与限深 1 跳受控转交工具（合并自已删除的 workspace_tasks.py） ──

WORKSPACE_TASKS_PLUGIN_NAME = "workspace_tasks"
SPECIALIST_HANDOFF_PLUGIN_NAME = "specialist_handoff"

LIST_WORKSPACE_TASKS_TOOL = "list_workspace_tasks"
DISPATCH_WORKSPACE_TASK_TOOL = "dispatch_workspace_task"
UPDATE_QUEUED_WORKSPACE_TASK_TOOL = "update_queued_workspace_task"
CANCEL_WORKSPACE_TASK_TOOL = "cancel_workspace_task"
HANDOFF_TO_AGENT_TOOL = "handoff_to_agent"

WORKSPACE_TASK_PROMPT_FRAGMENT = (
    "## 工作区任务编排工具使用指南\n"
    f"- `{LIST_WORKSPACE_TASKS_TOOL}`：查看当前工作区（项目或协作空间）的活跃、排队、挂起与近期主任务及开放会话。\n"
    f"- `{DISPATCH_WORKSPACE_TASK_TOOL}`：在当前工作区异步派发并行后台任务（续接已有会话传 `session_id`，新开独立并行轨道留空并填写 `topic_title`）；"
    "派发时务必提供自包含任务简报（含目标、背景、相关文件与预期交付）。\n"
    f"- `{UPDATE_QUEUED_WORKSPACE_TASK_TOOL}`：修改处于 `queued` 排队状态任务的指令正文（已开始执行的任务不可修改）。\n"
    f"- `{CANCEL_WORKSPACE_TASK_TOOL}`：取消当前工作区中正在排队、运行或挂起待审批的任务（不可取消当前自身运行）。"
)

LIST_WORKSPACE_TASKS_ENTRY = ToolCatalogEntry(
    model_name=LIST_WORKSPACE_TASKS_TOOL,
    display_name="查看工作区任务与会话队列",
    description="查看当前工作区（项目或协作空间）的活跃、排队、挂起与近期主任务列表及开放会话",
    tier="system",
)
DISPATCH_WORKSPACE_TASK_ENTRY = ToolCatalogEntry(
    model_name=DISPATCH_WORKSPACE_TASK_TOOL,
    display_name="派发工作区后台任务",
    description="在当前工作区中续接或新建独立会话并异步派发后台任务",
    tier="system",
)
UPDATE_QUEUED_WORKSPACE_TASK_ENTRY = ToolCatalogEntry(
    model_name=UPDATE_QUEUED_WORKSPACE_TASK_TOOL,
    display_name="修改排队中的工作区任务",
    description="修改当前工作区中尚未开始执行（queued 状态）的任务指令内容",
    tier="system",
)
CANCEL_WORKSPACE_TASK_ENTRY = ToolCatalogEntry(
    model_name=CANCEL_WORKSPACE_TASK_TOOL,
    display_name="取消工作区任务",
    description="取消当前工作区中正在排队、运行或等待审批的任务",
    tier="system",
)
HANDOFF_TO_AGENT_ENTRY = ToolCatalogEntry(
    model_name=HANDOFF_TO_AGENT_TOOL,
    display_name="受控转交其他智能体",
    description="当用户需求超出当前专职智能体职责或缺少所需工具权限时，限深 1 跳受控转交给主控助手或其他专职智能体",
    tier="system",
)


class SpaceWorkspaceAdapter(Protocol):
    """供协作空间域注册的容器适配器协议，使 sessions 域保持零 spaces 依赖。"""

    async def plan_handoff_target(
        self,
        db: AsyncSession,
        *,
        space_id: str,
        actor_id: int,
        target_agent_id: int | None,
        target_name: str,
        prompt: str,
        redis_enabled: bool = False,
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
        redis_enabled: bool = False,
        request_key: str | None = None,
        delivery_target_session_id: str | None = None,
    ) -> dict[str, Any]: ...

    async def list_handoff_targets(
        self,
        db: AsyncSession,
        *,
        space_id: str,
        exclude_agent_id: int | None,
        caller_actor_id: int,
    ) -> list[dict[str, Any]]: ...


class _ListWorkspaceTasksArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    active_only: bool = Field(default=False, description="为 true 时仅列出未结束的活跃与排队任务")
    limit: int = Field(default=20, ge=1, le=50, description="最多返回的任务条数")


class _DispatchWorkspaceTaskArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    prompt: str = Field(min_length=1, max_length=16384, description="下发给目标智能体的自包含任务指令")
    agent_id: int | None = Field(default=None, gt=0, description="目标专职智能体 ID；留空表示默认主控或群助手")
    session_id: str | None = Field(default=None, max_length=36, description="可选：续接指定开放会话 ID；留空则新建并行会话")
    topic_title: str | None = Field(default=None, max_length=64, description="新建会话时的简短中文标题")
    notify_on_complete: bool = Field(
        default=False,
        description="为 true 时，该后台任务进入终态后自动向当前发起会话投递反应式收件箱通知唤醒主控",
    )


class _UpdateQueuedWorkspaceTaskArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str = Field(min_length=1, max_length=36, description="处于 queued 状态的工作区任务运行 ID")
    input_text: str = Field(min_length=1, max_length=16384, description="修改后的任务指令正文")


class _CancelWorkspaceTaskArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str = Field(min_length=1, max_length=36, description="要取消的工作区任务运行 ID")


class _HandoffToAgentArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target: str = Field(
        min_length=1,
        max_length=64,
        description='目标智能体标识："coordinator"（主控/群助手）、"agent:<id>" 或纯数字 "<id>"',
    )
    reason: str = Field(min_length=1, max_length=512, description="转交原因说明（说明命中非职责或缺少工具/权限的具体原因）")
    context_summary: str = Field(
        default="",
        max_length=4000,
        description="可选：已核实的关键上下文、中间结论或文件线索摘要，帮助接棒智能体直接推进",
    )


@dataclass(frozen=True, slots=True)
class WorkspaceTaskToolDeps:
    """由 delegation.py 注入的工作区任务与受控转交运行时依赖，保持 subagent_tools.py 零反向导入。"""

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


def _derive_workspace_task_request_key(run_id: str, *, action_id: str | None, tool_call_id: str | None = None) -> str:
    stable_id = (action_id or "").strip() or (tool_call_id or "").strip()
    if stable_id:
        digest = sha256(f"{run_id}:{stable_id}".encode("utf-8")).hexdigest()[:24]
        return f"ws_task:{run_id}:{digest}"
    return f"ws_task:{run_id}:{uuid4().hex[:12]}"


def _dump_json(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


async def _load_agent_names_map(db: AsyncSession, agent_ids: Sequence[int | None]) -> dict[int, str]:
    ids = sorted({int(aid) for aid in agent_ids if aid is not None})
    if not ids:
        return {}
    rows = (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(ids)))).all()
    return {int(row.id): row.name for row in rows}


def _workspace_task_target_stmt(current_run: AgentRun, run_id: str):
    if current_run.space_id is not None:
        return select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.space_id == current_run.space_id,
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
        )
    if current_run.project_id is not None:
        return select(AgentRun).where(
            AgentRun.id == run_id,
            AgentRun.project_id == current_run.project_id,
            AgentRun.owner_id == current_run.owner_id,
            AgentRun.space_id.is_(None),
            AgentRun.parent_run_id.is_(None),
            AgentRun.is_deleted == 0,
        )
    return None


def _parse_handoff_target(raw_target: str) -> tuple[str, int | None]:
    cleaned = raw_target.strip()
    if cleaned.lower() == "coordinator":
        return "coordinator", None
    if cleaned.lower().startswith("agent:"):
        num_str = cleaned[6:].strip()
        if num_str.isdecimal() and int(num_str) > 0:
            return f"agent:{int(num_str)}", int(num_str)
    if cleaned.isdecimal() and int(cleaned) > 0:
        return f"agent:{int(cleaned)}", int(cleaned)
    raise ModelRetry('无效的 target 格式，请传 "coordinator"、"agent:<id>" 或正整数 "<id>"')


def _format_handoff_prompt(*, source_agent_name: str, reason: str, context_summary: str, original_user_message: str) -> str:
    parts = [
        f"[受控转交接棒说明] 本轮请求由专职智能体「{source_agent_name}」受控转交给你处理。",
        f"转交原因：{reason}",
    ]
    if context_summary.strip():
        parts.append(f"上游已核实上下文摘要：\n{context_summary.strip()}")
    header = "\n\n".join(parts)
    rendered = f"{header}\n\n用户原始请求：\n{original_user_message}" if original_user_message else header
    if len(rendered) > MAX_CHILD_INPUT_CHARS:
        raise ValueError(f"受控转交完整提示词长度（{len(rendered)} 字符）超过上限（{MAX_CHILD_INPUT_CHARS} 字符），拒绝静默截断")
    return rendered


def _build_handoff_prompt_fragment(agent: AgentConfig, targets: Sequence[dict[str, Any]]) -> str:
    card = normalize_delegation_card(agent.delegation_card)
    lines = [
        "# 专职边界与受控转交协议（handoff_to_agent）",
        f"你当前以专职智能体「{agent.name}」身份直接应答。",
    ]
    if card.get("when_to_use"):
        lines.append(f"- 你的适用场景：{card['when_to_use']}")
    if card.get("non_goals"):
        lines.append(f"- 你的明确非职责（non_goals）：{card['non_goals']}")
    lines.extend(
        [
            "## 何时必须调用 handoff_to_agent",
            "- 当用户诉求命中你的非职责（non_goals）、明显属于下方其他专职智能体的专业领域，或需要你当前未装备的技能/MCP 工具/权限时，严禁硬答、猜测或编造；",
            '- 必须调用 `handoff_to_agent(target="coordinator" | "agent:<id>" | "<id>", reason="...", context_summary="...")` '
            "将任务受控转交，调用成功后向用户简明说明已转交即可。",
            "- 若需求属于你的职责且你具备所需能力，直接高质量完成回答，不要无故转交。",
            "<handoff_targets>",
        ]
    )
    for item in targets:
        lines.append(
            format_specialist_roster_line(
                str(item.get("name") or item.get("target") or "智能体"),
                target_ref=f"target={item['target']}",
                description=item.get("description"),
                delegation_card=item.get("delegation_card"),
                skills=item.get("skills") or (),
                mcp_tools=item.get("mcp_tools") or (),
                tools=item.get("tools") or (),
            )
        )
    lines.append("</handoff_targets>")
    return "\n".join(lines)


def _serialize_existing_run_payload(existing_run: AgentRun, existing_sess: AgentSession | None) -> dict[str, Any]:
    return {
        "run_id": existing_run.id,
        "session_id": existing_run.session_id,
        "thread_id": existing_run.thread_id,
        "topic_title": existing_sess.title if existing_sess is not None else (existing_run.display_name or ""),
        "agent_id": existing_run.agent_id,
        "state": existing_run.state,
        "notify_on_complete": bool(existing_run.delivery_target_session_id),
    }


def _existing_handoff_payload(existing_handoff: AgentRun) -> dict[str, Any]:
    return {
        "handed_off": True,
        "already_created": True,
        "run_id": existing_handoff.id,
        "session_id": existing_handoff.session_id,
        "thread_id": existing_handoff.thread_id,
        "target_agent_id": existing_handoff.agent_id,
        "state": existing_handoff.state,
    }


def _validate_dispatch_lease_and_epoch(
    ctx: ToolContext,
    current_run: AgentRun,
    origin_session_row: AgentSession | None,
) -> int:
    if current_run.state != RunState.RUNNING:
        raise ModelRetry("当前运行已取消或不再处于执行状态，已中止派发工作区任务")
    try:
        current_attempt = attempt_from_run(current_run)
    except RunConflictError:
        raise ModelRetry("当前运行执行租约已失效，已中止派发工作区任务") from None
    if not ctx.lease_token or current_attempt.token != ctx.lease_token or int(current_run.owner_id) != int(ctx.owner_id):
        raise ModelRetry("当前运行执行权或租约令牌不匹配，已中止派发工作区任务")
    authorized_inv = ctx.runtime.authorized_invocation
    if authorized_inv is not None:
        if authorized_inv.decision.is_denied:
            raise ModelRetry("当前工具调用授权已失效，已中止派发工作区任务")
        if int(authorized_inv.principal.tenant_id) != current_attempt.tenant_id:
            raise ModelRetry("当前工具调用租户主体不匹配，已中止派发工作区任务")
        if int(authorized_inv.principal.run_owner_id) != int(current_run.owner_id):
            raise ModelRetry("当前工具调用执行主体与运行所有者不匹配，已中止派发工作区任务")
        if authorized_inv.action_id and ctx.runtime.action_id and authorized_inv.action_id != ctx.runtime.action_id:
            raise ModelRetry("当前工具调用动作标识与授权凭据不匹配，已中止派发工作区任务")
        if authorized_inv.tool_call_id and ctx.runtime.tool_call_id and authorized_inv.tool_call_id != ctx.runtime.tool_call_id:
            raise ModelRetry("当前工具调用标识与授权凭据不匹配，已中止派发工作区任务")
    run_cancel_epoch = max(0, int(current_run.cancel_epoch or 0))
    if current_run.session_id is not None:
        if origin_session_row is None or origin_session_row.is_deleted != 0:
            raise ModelRetry("发起会话不存在或已删除，已中止派发工作区任务")
        if max(0, int(origin_session_row.cancel_epoch or 0)) != run_cancel_epoch:
            raise ModelRetry("当前会话已触发取消且取消世代已递增，已中止派发工作区任务")
    return run_cancel_epoch


def build_list_workspace_tasks_tool(context: ToolContext, *, deps: WorkspaceTaskToolDeps) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_only = bool(args["active_only"])
        limit = int(args["limit"])
        async with ctx.sessions() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None:
                raise ModelRetry("当前运行不存在")

            is_space = current_run.space_id is not None and current_run.agent_id is None
            is_project = current_run.project_id is not None and current_run.space_id is None
            if not (is_space or is_project):
                raise ModelRetry("当前运行不在项目工作区或协作空间内，无法查询工作区任务")

            if is_space:
                assert current_run.space_id is not None
                conds = [AgentRun.space_id == current_run.space_id, AgentRun.parent_run_id.is_(None), AgentRun.is_deleted == 0]
                raw_sessions = await deps.list_space_topic_sessions(db, current_run.space_id, include_archived=False, limit=20)
                open_sessions_data = [
                    {
                        "session_id": s.id,
                        "agent_id": s.agent_id,
                        "agent_name": "群助手" if s.agent_id is None else s.agent_id,
                        "title": s.title,
                        "updated_at": s.updated_at.isoformat(),
                    }
                    for s in raw_sessions
                ]
                session_agent_ids = [s.agent_id for s in raw_sessions]
                default_label, workspace_kind = "群助手", "space"
            else:
                conds = [
                    AgentRun.project_id == current_run.project_id,
                    AgentRun.owner_id == current_run.owner_id,
                    AgentRun.space_id.is_(None),
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.is_deleted == 0,
                ]
                proj_sessions = list(
                    (
                        await db.scalars(
                            select(AgentSession)
                            .where(
                                AgentSession.project_id == current_run.project_id,
                                AgentSession.owner_id == current_run.owner_id,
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
                open_sessions_data = [
                    {
                        "session_id": s.id,
                        "agent_id": s.agent_id,
                        "agent_name": "默认主控" if s.agent_id is None else s.agent_id,
                        "title": s.title,
                        "updated_at": (s.update_time or s.create_time).isoformat(),
                    }
                    for s in proj_sessions
                ]
                session_agent_ids = [s.agent_id for s in proj_sessions]
                default_label, workspace_kind = "默认主控", "project"
            if active_only:
                conds.append(AgentRun.state.not_in(TERMINAL_STATES))
            runs = list((await db.scalars(select(AgentRun).where(*conds).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).limit(limit))).all())
            agent_names = await _load_agent_names_map(db, [*(r.agent_id for r in runs), *session_agent_ids])
            return _dump_json(
                {
                    "workspace_kind": workspace_kind,
                    "tasks": [
                        {
                            "run_id": r.id,
                            "session_id": r.session_id,
                            "agent_id": r.agent_id,
                            "agent_name": default_label if r.agent_id is None else agent_names.get(r.agent_id, f"智能体#{r.agent_id}"),
                            "state": r.state,
                            "is_current_run": r.id == ctx.run_id,
                            "task_progress": summarize_task_list_progress(r.task_list) or None,
                            "created_at": r.create_time.isoformat(),
                        }
                        for r in runs
                    ],
                    "open_sessions": [
                        {
                            **item,
                            "agent_name": (
                                default_label if item["agent_id"] is None else agent_names.get(item["agent_id"], f"智能体#{item['agent_id']}")
                            ),
                        }
                        for item in open_sessions_data
                    ],
                }
            )

    return make_native_tool(
        name=LIST_WORKSPACE_TASKS_ENTRY.model_name,
        description=LIST_WORKSPACE_TASKS_ENTRY.description,
        handler=_run,
        args_model=_ListWorkspaceTasksArgs,
        base_context=context,
    )


def build_dispatch_workspace_task_tool(context: ToolContext, *, deps: WorkspaceTaskToolDeps) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        prompt: str = str(args["prompt"]).strip()
        target_agent_id: int | None = args["agent_id"]
        explicit_session_id: str | None = (args["session_id"] or "").strip() or None
        topic_title: str | None = (args["topic_title"] or "").strip() or None
        notify_on_complete: bool = bool(args.get("notify_on_complete", False))
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False
        signals = PostCommitSignals()
        task_request_key = _derive_workspace_task_request_key(
            ctx.run_id,
            action_id=ctx.runtime.action_id,
            tool_call_id=ctx.runtime.tool_call_id or ctx.active_call_id,
        )
        has_deterministic_key = bool((ctx.runtime.action_id or "").strip() or (ctx.runtime.tool_call_id or "").strip() or (ctx.active_call_id or "").strip())

        async with ctx.sessions.begin() as db:
            # 严格遵守全局锁序 SESSION -> RUN：先锁发起会话再锁当前运行
            peeked_session_id = await db.scalar(select(AgentRun.session_id).where(AgentRun.id == ctx.run_id, AgentRun.is_deleted == 0))
            origin_session_row: AgentSession | None = None
            if peeked_session_id is not None:
                origin_session_row = await db.scalar(
                    select(AgentSession)
                    .where(AgentSession.id == peeked_session_id, AgentSession.is_deleted == 0)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            current_run = await db.scalar(
                select(AgentRun).where(AgentRun.id == ctx.run_id, AgentRun.is_deleted == 0).with_for_update().execution_options(populate_existing=True)
            )
            if current_run is None:
                raise ModelRetry("当前运行不存在")
            if current_run.session_id is not None and (origin_session_row is None or origin_session_row.id != current_run.session_id):
                origin_session_row = await db.scalar(
                    select(AgentSession)
                    .where(AgentSession.id == current_run.session_id, AgentSession.is_deleted == 0)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )

            origin_cancel_epoch = _validate_dispatch_lease_and_epoch(ctx, current_run, origin_session_row)
            origin_session_id = current_run.session_id if (notify_on_complete and current_run.session_id) else None
            budget_action_id = f"workspace_task:{task_request_key}"

            if current_run.space_id is not None and current_run.agent_id is None:
                adapter = deps.get_space_adapter()
                if adapter is None:
                    raise ModelRetry("协作空间工作区适配器未就绪，无法派发空间任务")
                actor_id = int(current_run.triggered_by_user_id or current_run.owner_id)
                existing_space_run = (
                    await db.scalar(
                        select(AgentRun).where(
                            AgentRun.owner_id == actor_id,
                            AgentRun.request_key == task_request_key,
                            AgentRun.space_id == current_run.space_id,
                            AgentRun.is_deleted == 0,
                        )
                    )
                    if has_deterministic_key
                    else None
                )
                if existing_space_run is not None:
                    existing_sess = await db.get(AgentSession, existing_space_run.session_id) if existing_space_run.session_id else None
                    payload = _serialize_existing_run_payload(existing_space_run, existing_sess)
                else:
                    await deps.enforce_dispatch_depth_and_budget(db, ctx=ctx, current_run=current_run, budget_action_id=budget_action_id)
                    actor = await db.get(Admin, actor_id)
                    actor_name = ((actor.nickname or actor.username) if actor is not None else None) or f"用户#{actor_id}"
                    try:
                        result = await adapter.dispatch_task(
                            db,
                            space_id=current_run.space_id,
                            actor_id=actor_id,
                            actor_name=actor_name,
                            prompt=prompt,
                            agent_id=target_agent_id,
                            session_id=explicit_session_id,
                            topic_title=topic_title,
                            trigger_message_seq=current_run.trigger_message_seq,
                            dispatched_by_run_id=ctx.run_id,
                            trigger_source=(
                                RunTriggerSource.AMBIENT.value if current_run.trigger_source == RunTriggerSource.AMBIENT.value else None
                            ),
                            mcp_settings=ctx.settings.mcp if ctx.settings is not None else None,
                            run_settings=ctx.settings.run if ctx.settings is not None else None,
                            redis_enabled=redis_enabled,
                            request_key=task_request_key,
                            delivery_target_session_id=origin_session_id,
                        )
                    except CustomException as exc:
                        raise ModelRetry(str(exc.detail)) from None
                    spawned_id = str(result.get("run_id") or "").strip()
                    if spawned_id:
                        if origin_session_id is not None:
                            await deps.bind_delivery_credential(
                                db,
                                spawned_run_id=spawned_id,
                                origin_session_id=origin_session_id,
                                origin_cancel_epoch=origin_cancel_epoch,
                                dispatched_by_run_id=ctx.run_id,
                            )
                        else:
                            await deps.record_dispatch_meta(db, spawned_run_id=spawned_id, dispatched_by_run_id=ctx.run_id)
                    await deps.settle_budget_action(db, run_id=current_run.id, action_id=budget_action_id, actual_units=1, unknown=False)
                    payload = {**result, "notify_on_complete": notify_on_complete}
                signals = pop_post_commit_signals(db)
            elif current_run.project_id is not None and current_run.space_id is None:
                owner_id = current_run.owner_id
                existing_proj_run = (
                    await db.scalar(
                        select(AgentRun).where(
                            AgentRun.owner_id == owner_id,
                            AgentRun.request_key == task_request_key,
                            AgentRun.project_id == current_run.project_id,
                            AgentRun.space_id.is_(None),
                            AgentRun.is_deleted == 0,
                        )
                    )
                    if has_deterministic_key
                    else None
                )
                if existing_proj_run is not None:
                    existing_sess = await db.get(AgentSession, existing_proj_run.session_id) if existing_proj_run.session_id else None
                    payload = _serialize_existing_run_payload(existing_proj_run, existing_sess)
                else:
                    await deps.enforce_dispatch_depth_and_budget(db, ctx=ctx, current_run=current_run, budget_action_id=budget_action_id)
                    payload = await deps.dispatch_project_task(
                        db,
                        ctx=ctx,
                        current_run=current_run,
                        prompt=prompt,
                        target_agent_id=target_agent_id,
                        explicit_session_id=explicit_session_id,
                        topic_title=topic_title,
                        task_request_key=task_request_key,
                        budget_action_id=budget_action_id,
                        origin_session_id=origin_session_id,
                        origin_cancel_epoch=origin_cancel_epoch,
                        notify_on_complete=notify_on_complete,
                    )
                signals = pop_post_commit_signals(db)
            else:
                raise ModelRetry("当前运行不在项目工作区或协作空间内，无法派发工作区任务")

        if signals:
            await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=redis_enabled)
        return _dump_json(payload)

    return make_native_tool(
        name=DISPATCH_WORKSPACE_TASK_ENTRY.model_name,
        description=DISPATCH_WORKSPACE_TASK_ENTRY.description,
        handler=_run,
        args_model=_DispatchWorkspaceTaskArgs,
        base_context=context,
    )


def build_update_queued_workspace_task_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        run_id: str = str(args["run_id"]).strip()
        input_text: str = str(args["input_text"]).strip()
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False
        signals = PostCommitSignals()

        async with ctx.sessions.begin() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None:
                raise ModelRetry("当前运行不存在")
            stmt = _workspace_task_target_stmt(current_run, run_id)
            if stmt is None:
                raise ModelRetry("当前运行不在项目工作区或协作空间内")
            target = await db.scalar(stmt)
            if target is None:
                raise ModelRetry(f"未在当前工作区找到任务 {run_id}")
            actor_id = int(current_run.triggered_by_user_id or current_run.owner_id)
            try:
                updated = await update_queued_run_by_actor(db, target.id, actor_id, input_text=input_text)
            except (PermissionError, RunNotFoundError, RunConflictError) as exc:
                raise ModelRetry(str(exc)) from None
            signals = pop_post_commit_signals(db)
            payload = {"run_id": updated.id, "state": updated.state, "version": updated.version, "updated": True}

        if signals:
            await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=redis_enabled)
        return _dump_json(payload)

    return make_native_tool(
        name=UPDATE_QUEUED_WORKSPACE_TASK_ENTRY.model_name,
        description=UPDATE_QUEUED_WORKSPACE_TASK_ENTRY.description,
        handler=_run,
        args_model=_UpdateQueuedWorkspaceTaskArgs,
        base_context=context,
    )


def build_cancel_workspace_task_tool(context: ToolContext) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        run_id: str = str(args["run_id"]).strip()
        if run_id == ctx.run_id:
            raise ModelRetry("不能取消当前正在执行的自身任务")
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False
        signals = PostCommitSignals()

        async with ctx.sessions.begin() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is None:
                raise ModelRetry("当前运行不存在")
            stmt = _workspace_task_target_stmt(current_run, run_id)
            if stmt is None:
                raise ModelRetry("当前运行不在项目工作区或协作空间内")
            target = await db.scalar(stmt)
            if target is None:
                raise ModelRetry(f"未在当前工作区找到任务 {run_id}")
            actor_id = int(current_run.triggered_by_user_id or current_run.owner_id)
            try:
                cancelled = await request_cancel(db, target.id, actor_id)
            except (PermissionError, RunNotFoundError, RunConflictError) as exc:
                raise ModelRetry(str(exc)) from None
            queue_run_notification(db, cancelled.id, terminal=(cancelled.state in TERMINAL_STATES))
            signals = pop_post_commit_signals(db)
            payload = {"run_id": cancelled.id, "state": cancelled.state, "cancelled": True}

        if signals:
            await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=redis_enabled)
        return _dump_json(payload)

    return make_native_tool(
        name=CANCEL_WORKSPACE_TASK_ENTRY.model_name,
        description=CANCEL_WORKSPACE_TASK_ENTRY.description,
        handler=_run,
        args_model=_CancelWorkspaceTaskArgs,
        base_context=context,
    )


def build_handoff_to_agent_tool(context: ToolContext, *, deps: WorkspaceTaskToolDeps) -> Tool[Any]:
    async def _run(ctx: ToolContext, args: dict[str, Any]) -> str:
        raw_target = str(args["target"]).strip()
        reason = str(args["reason"]).strip()[:512]
        context_summary = str(args.get("context_summary") or "").strip()
        normalized_target, parsed_agent_id = _parse_handoff_target(raw_target)
        redis_enabled = bool(ctx.settings.run.redis_enabled) if ctx.settings is not None else False
        signals = PostCommitSignals()

        matched: dict[str, Any] | None = None
        handoff_plan: dict[str, Any] | None = None
        art_ids: list[str] = []
        ctx_ids: set[str] = set()
        handoff_prompt = ""

        # Phase 1: 无锁只读预检与外部空间路由决策（持有 AgentRun FOR UPDATE 期间不做外部 LLM HTTP I/O）
        async with ctx.sessions() as ro_db:
            ro_run = await ro_db.get(AgentRun, ctx.run_id)
            if (
                ro_run is None
                or ro_run.state != RunState.RUNNING
                or ro_run.lease_token != ctx.lease_token
                or ro_run.parent_run_id is not None
                or ro_run.agent_id is None
            ):
                raise ModelRetry("当前运行状态已失效，无法发起受控转交")
            if ro_run.handoff_from_run_id is not None:
                raise ModelRetry("受控转交严格限制为 1 跳，接棒运行不允许再次转交")
            if parsed_agent_id is not None and parsed_agent_id == ro_run.agent_id:
                raise ModelRetry("不能将任务转交给当前正在执行的智能体自身")

            existing_handoff = await ro_db.scalar(select(AgentRun).where(AgentRun.handoff_from_run_id == ro_run.id, AgentRun.is_deleted == 0))
            if existing_handoff is not None:
                return _dump_json(_existing_handoff_payload(existing_handoff))

            source_agent = await ro_db.get(AgentConfig, ro_run.agent_id)
            if source_agent is None or source_agent.is_system_default:
                raise ModelRetry("仅直达专职智能体允许发起受控转交")

            orig_msg, orig_atts = await load_run_user_message_and_attachments(ro_db, ro_run.id)
            art_ids = [a.artifact_id for a in orig_atts]
            ctx_ids = {a.artifact_id for a in orig_atts if a.included_in_context}
            handoff_prompt = _format_handoff_prompt(
                source_agent_name=source_agent.name,
                reason=reason,
                context_summary=context_summary,
                original_user_message=orig_msg.content if orig_msg is not None else "",
            )

            if ro_run.space_id is not None:
                adapter = deps.get_space_adapter()
                if adapter is None:
                    raise ModelRetry("协作空间工作区适配器未就绪，无法发起空间受控转交")
                actor_id = int(ro_run.triggered_by_user_id or ro_run.owner_id)
                allowed_targets = await adapter.list_handoff_targets(
                    ro_db,
                    space_id=ro_run.space_id,
                    exclude_agent_id=ro_run.agent_id,
                    caller_actor_id=actor_id,
                )
                matched = next(
                    (
                        item
                        for item in allowed_targets
                        if item.get("target") == normalized_target
                        or (parsed_agent_id is not None and item.get("agent_id") == parsed_agent_id)
                    ),
                    None,
                )
                if matched is None:
                    raise ModelRetry(f"目标 {raw_target} 不在当前协作空间的可转交清单中或不可用")
                try:
                    handoff_plan = await adapter.plan_handoff_target(
                        ro_db,
                        space_id=ro_run.space_id,
                        actor_id=actor_id,
                        target_agent_id=matched.get("agent_id"),
                        target_name=str(matched.get("name") or ""),
                        prompt=handoff_prompt,
                        redis_enabled=redis_enabled,
                    )
                except CustomException as exc:
                    raise ModelRetry(str(exc.detail)) from None

        # Phase 2: 毫秒级短写事务
        async with ctx.sessions.begin() as db:
            current_run = await db.scalar(select(AgentRun).where(AgentRun.id == ctx.run_id).with_for_update())
            if (
                current_run is None
                or current_run.state != RunState.RUNNING
                or current_run.lease_token != ctx.lease_token
                or current_run.parent_run_id is not None
                or current_run.agent_id is None
            ):
                raise ModelRetry("当前运行状态已失效，无法发起受控转交")
            if current_run.handoff_from_run_id is not None:
                raise ModelRetry("受控转交严格限制为 1 跳，接棒运行不允许再次转交")
            if parsed_agent_id is not None and parsed_agent_id == current_run.agent_id:
                raise ModelRetry("不能将任务转交给当前正在执行的智能体自身")

            existing_handoff = await db.scalar(select(AgentRun).where(AgentRun.handoff_from_run_id == current_run.id, AgentRun.is_deleted == 0))
            if existing_handoff is not None:
                return _dump_json(_existing_handoff_payload(existing_handoff))

            if current_run.space_id is not None:
                adapter = deps.get_space_adapter()
                if adapter is None:
                    raise ModelRetry("协作空间工作区适配器未就绪，无法发起空间受控转交")
                assert matched is not None
                actor_id = int(current_run.triggered_by_user_id or current_run.owner_id)
                actor = await db.get(Admin, actor_id)
                actor_name = ((actor.nickname or actor.username) if actor is not None else None) or f"用户#{actor_id}"
                try:
                    loaded_arts = await load_accessible_artifacts_by_ids(db, actor_id, art_ids) if art_ids else []
                except (CustomException, ArtifactError) as exc:
                    raise ModelRetry(str(exc.detail if isinstance(exc, CustomException) else exc)) from None
                try:
                    dispatched = await adapter.dispatch_task(
                        db,
                        space_id=current_run.space_id,
                        actor_id=actor_id,
                        actor_name=actor_name,
                        prompt=handoff_prompt,
                        agent_id=matched.get("agent_id"),
                        session_id=None,
                        topic_title=None,
                        trigger_message_seq=current_run.trigger_message_seq,
                        dispatched_by_run_id=current_run.id,
                        trigger_source=(RunTriggerSource.AMBIENT.value if current_run.trigger_source == RunTriggerSource.AMBIENT.value else None),
                        handoff_from_run_id=current_run.id,
                        handoff_reason=reason,
                        handoff_plan=handoff_plan,
                        attachments=loaded_arts,
                        context_artifact_ids=ctx_ids,
                        mcp_settings=ctx.settings.mcp if ctx.settings is not None else None,
                        run_settings=ctx.settings.run if ctx.settings is not None else None,
                        redis_enabled=redis_enabled,
                    )
                except CustomException as exc:
                    raise ModelRetry(str(exc.detail)) from None
                if isinstance(dispatched.get("session_id"), str) and dispatched["session_id"]:
                    try:
                        await deps.transfer_pending_delivery_targets(
                            db,
                            source_run_id=current_run.id,
                            target_session_id=str(dispatched["session_id"]),
                            target_thread_id=str(dispatched["thread_id"]) if isinstance(dispatched.get("thread_id"), str) else None,
                            target_run_id=str(dispatched["run_id"]) if isinstance(dispatched.get("run_id"), str) else None,
                        )
                    except RootBudgetExceededError as exc:
                        raise ModelRetry(f"目标根任务配额不足，已拒绝受控转交：{exc}") from None
                signals = pop_post_commit_signals(db)
                payload = {
                    "handed_off": True,
                    "target": matched.get("target"),
                    "target_agent_id": dispatched.get("agent_id"),
                    "target_agent_name": matched.get("name"),
                    "run_id": dispatched.get("run_id"),
                    "session_id": dispatched.get("session_id"),
                    "thread_id": dispatched.get("thread_id"),
                    "state": dispatched.get("state"),
                }
            else:
                payload = await deps.dispatch_personal_handoff(
                    db,
                    ctx=ctx,
                    current_run=current_run,
                    normalized_target=normalized_target,
                    parsed_agent_id=parsed_agent_id,
                    reason=reason,
                    handoff_prompt=handoff_prompt,
                    art_ids=art_ids,
                    ctx_ids=ctx_ids,
                )
                signals = pop_post_commit_signals(db)

        if signals:
            await flush_post_commit_signals(ctx.sessions, signals, redis_enabled=redis_enabled)
        return _dump_json(payload)

    return make_native_tool(
        name=HANDOFF_TO_AGENT_ENTRY.model_name,
        description=HANDOFF_TO_AGENT_ENTRY.description,
        handler=_run,
        args_model=_HandoffToAgentArgs,
        base_context=context,
    )


class SubagentWorkspaceTaskToolSource:
    """容器无关的工作区任务编排工具源（单人项目工作区主运行 & 协作空间内置群助手）。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        LIST_WORKSPACE_TASKS_ENTRY,
        DISPATCH_WORKSPACE_TASK_ENTRY,
        UPDATE_QUEUED_WORKSPACE_TASK_ENTRY,
        CANCEL_WORKSPACE_TASK_ENTRY,
    )

    def __init__(self, deps: WorkspaceTaskToolDeps) -> None:
        self._deps = deps

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or run.parent_run_id is not None or run.automation_id is not None:
            return ()
        is_project_main = run.project_id is not None and run.space_id is None
        is_space_assistant = run.space_id is not None and run.agent_id is None
        if not (is_project_main or is_space_assistant):
            return ()

        effective_tier = context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run)
        resource_id = run.space_id or run.project_id or run.id
        deps = self._deps
        return (
            build_tool_spec(
                ToolDefinition(
                    name=LIST_WORKSPACE_TASKS_ENTRY.model_name,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.TOOL,
                    display_name=LIST_WORKSPACE_TASKS_ENTRY.display_name,
                    prompt_fragment=WORKSPACE_TASK_PROMPT_FRAGMENT,
                    prompt_group="workspace_tasks",
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                ),
                factory=lambda tc: build_list_workspace_tasks_tool(tc, deps=deps),
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="workspace_task",
                resource_id=resource_id,
            ),
            build_tool_spec(
                ToolDefinition(
                    name=DISPATCH_WORKSPACE_TASK_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=DISPATCH_WORKSPACE_TASK_ENTRY.display_name,
                    action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
                    default_requires_approval=False,
                ),
                factory=lambda tc: build_dispatch_workspace_task_tool(tc, deps=deps),
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="workspace_task",
                resource_id=resource_id,
            ),
            build_tool_spec(
                ToolDefinition(
                    name=UPDATE_QUEUED_WORKSPACE_TASK_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=UPDATE_QUEUED_WORKSPACE_TASK_ENTRY.display_name,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=False,
                ),
                factory=build_update_queued_workspace_task_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="workspace_task",
                resource_id=resource_id,
            ),
            build_tool_spec(
                ToolDefinition(
                    name=CANCEL_WORKSPACE_TASK_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.TOOL,
                    display_name=CANCEL_WORKSPACE_TASK_ENTRY.display_name,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=False,
                ),
                factory=build_cancel_workspace_task_tool,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="workspace_task",
                resource_id=resource_id,
            ),
        )


class SubagentHandoffToolSource:
    """直达专职主运行的限深 1 跳受控转交工具源。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (HANDOFF_TO_AGENT_ENTRY,)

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
        agent = await db.get(AgentConfig, run.agent_id)
        if agent is None or agent.is_deleted != 0 or agent.is_system_default:
            return ()

        if run.space_id is not None:
            adapter = self._deps.get_space_adapter()
            if adapter is None:
                return ()
            actor_id = int(run.triggered_by_user_id or run.owner_id)
            targets = await adapter.list_handoff_targets(
                db,
                space_id=run.space_id,
                exclude_agent_id=run.agent_id,
                caller_actor_id=actor_id,
            )
        else:
            targets = await self._deps.list_personal_handoff_targets(
                db,
                owner_id=run.owner_id,
                exclude_agent_id=run.agent_id,
            )
        if not targets:
            return ()

        effective_tier = context.access_tier if context.access_tier is not None else await resolve_run_access_tier(db, run)
        fragment = _build_handoff_prompt_fragment(agent, targets)
        deps = self._deps
        return (
            build_tool_spec(
                ToolDefinition(
                    name=HANDOFF_TO_AGENT_ENTRY.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    call_kind=RunCallKind.TOOL,
                    display_name=HANDOFF_TO_AGENT_ENTRY.display_name,
                    prompt_fragment=fragment,
                    prompt_group="handoff",
                    consumes_tool_budget=False,
                    uses_execution_slot=False,
                    exclusive_scope="turn",
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=False,
                ),
                factory=lambda tc: build_handoff_to_agent_tool(tc, deps=deps),
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                access_tier=effective_tier,
                resource_type="agent",
                resource_id=str(run.agent_id or ""),
            ),
        )
