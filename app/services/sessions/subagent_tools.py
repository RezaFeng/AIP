# -*- coding: utf-8 -*-
"""子代理编排工具实现与 JSON Schema 批处理校验汇总（零反向依赖 delegation.py）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
import json
import re
from typing import Any, Literal

import jsonschema
from pydantic import BaseModel, ConfigDict, Field, create_model, model_validator
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy import func, select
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
from app.core.settings import ArtifactStorageSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.run import AgentRun, AgentRunEvent
from app.services.artifacts.access import load_accessible_artifacts_by_ids
from app.services.artifacts.codecs import ArtifactError
from app.services.artifacts.context import uploaded_artifacts
from app.services.artifacts.store import save_deliverable_text
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    PostCommitSignals,
    RunConflictError,
    RunNotFoundError,
    flush_post_commit_signals,
    pop_post_commit_signals,
    queue_run_notification,
    queue_worker_wakeup,
    request_cancel,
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
    ToolSpec,
    build_tool_spec,
    make_native_tool,
)

DELEGATE_TO_AGENT_TOOL = "delegate_to_agent"
AWAIT_SUBAGENTS_TOOL = "await_subagents"
SEND_MESSAGE_TO_SUBAGENT_TOOL = "send_message_to_subagent"
CANCEL_SUBAGENT_TOOL = "cancel_subagent"
MAP_SUBAGENTS_TOOL = "map_subagents"

ROSTER_PROMPT_LIMIT = 20
MAX_CHILD_INPUT_CHARS = MAX_RUN_INPUT_CHARS
DEFAULT_MAX_SUBAGENTS_PER_WAVE = RunRuntimeSettings().max_subagents_per_wave
DEFAULT_MAX_MAP_ITEMS_PER_CALL = RunRuntimeSettings().max_map_items_per_call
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

_TEMPLATE_PLACEHOLDER_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*)\}")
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


class MapSubagentsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[dict[str, Any] | str] = Field(
        min_length=1,
        max_length=64,
        description="待确定性批处理的条目列表（每项为字符串或字典对象；单次直接提交全部条目，服务端按并发槽位自动滑动窗口执行并汇总，无需手动分批翻页）。",
    )
    instruction_template: str = Field(
        min_length=1,
        max_length=MAX_CHILD_INPUT_CHARS,
        description="子任务指令模板，支持 {item}、{index} 及条目字典键名占位符（如 {title}）。",
        examples=["分析条目 {title} 并输出 JSON 摘要"],
    )
    role: str = Field(default="batch_worker", min_length=1, max_length=64, description="临时子代理角色标签（agent_id 为空时生效）。")
    agent_id: int | None = Field(default=None, gt=0, description="可选；指定系统专职 Agent ID 执行所有批处理条目。")
    model_tier: ModelTier = Field(default="fast", description="模型分档路由，批处理默认 fast 轻量模型。")
    enable_code_execution: bool = Field(
        default=False,
        description="批处理子代理默认 false 不分配代码执行沙箱；仅在单条目确需运行 Python/Shell 时显式设 true。",
    )
    workspace_mode: AgentWorkspaceMode = Field(
        default=AgentWorkspaceMode.READONLY,
        description="批处理子代理工作区模式，默认 readonly 零容器只读共享。",
    )
    output_schema: dict[str, Any] | None = Field(default=None, description="可选；用于校验每条子代理返回 JSON 的 JSON Schema。")
    input_artifact_ids_by_item: list[list[str]] | None = Field(
        default=None,
        description="可选；与 items 一一对应的输入产物 ID 二维列表，按条目挂载至对应子代理 /input/。",
    )
    plan_item_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="可选；显式绑定的父运行任务清单步骤 ID，用于将批处理子代理稳定关联至对应计划项。",
        examples=["step-batch-1", None],
    )

    @model_validator(mode="after")
    def _validate_artifacts_length(self) -> MapSubagentsIn:
        if self.input_artifact_ids_by_item is not None and len(self.input_artifact_ids_by_item) != len(self.items):
            raise ValueError("input_artifact_ids_by_item 长度必须与 items 保持一致")
        if self.plan_item_id is not None:
            cleaned_pid = self.plan_item_id.strip()
            self.plan_item_id = cleaned_pid or None
        return self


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
                description=(
                    f"本波次并行委派的子任务列表（单次最多 {limit} 个，适合异构/探索型任务；"
                    "若超过该数量且属于同构大批量确定性任务，请改用 map_subagents 一次性提交由服务端自动滑动窗口执行）。"
                ),
            ),
        ),
    )


@lru_cache(maxsize=32)
def _map_args_model(max_items: int) -> type[MapSubagentsIn]:
    limit = max(1, int(max_items))
    return create_model(
        f"MapSubagentsInMax{limit}",
        __base__=MapSubagentsIn,
        items=(
            list[dict[str, Any] | str],
            Field(
                min_length=1,
                max_length=limit,
                description=(
                    f"待确定性批处理的条目列表（单次最多直接提交 {limit} 条，服务端按并发槽位自动滑动窗口执行并汇总，无需手动分批翻页）。"
                ),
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


async def aggregate_map_subagents_results(
    db: AsyncSession,
    parent_run_id: str,
    results: Sequence[Mapping[str, Any]],
    *,
    output_schema: Mapping[str, Any] | None = None,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> dict[str, Any]:
    """将 map_subagents 全部子代理结果按 Schema 校验并汇总持久化为 JSONL 交付物。"""
    records: list[dict[str, Any]] = []
    succeeded = 0
    failed = 0
    valid_count = 0
    invalid_count = 0

    for idx, entry in enumerate(results):
        state = str(entry.get("state") or "")
        run_id = str(entry.get("run_id") or "")
        raw_answer = str(entry.get("answer") or "")
        if state == RunState.COMPLETED:
            succeeded += 1
        else:
            failed += 1
        parsed_data: Any = None
        is_valid = False
        val_error: str | None = None
        if state != RunState.COMPLETED:
            val_error = f"子运行未成功完成（state={state}）"
        elif output_schema is not None:
            parsed_data, parse_err = extract_json_value(raw_answer)
            if parse_err is not None:
                val_error = parse_err
            else:
                is_valid, val_error = validate_against_schema(parsed_data, output_schema)
        else:
            parsed_data, parse_err = extract_json_value(raw_answer)
            if parse_err is not None:
                parsed_data = raw_answer
            is_valid = True

        if is_valid:
            valid_count += 1
        else:
            invalid_count += 1

        record: dict[str, Any] = {
            "index": idx,
            "run_id": run_id,
            "state": state,
            "valid": is_valid,
            "data": parsed_data,
        }
        if val_error is not None:
            record["validation_error"] = val_error
        if not is_valid:
            record["raw_answer"] = raw_answer
        records.append(record)

    jsonl_text = "\n".join(json.dumps(rec, ensure_ascii=False) for rec in records) or "{}"
    jsonl_artifact_id: str | None = None
    jsonl_filename: str | None = None
    parent_run = await db.get(AgentRun, parent_run_id)
    if parent_run is not None:
        try:
            saved = await save_deliverable_text(
                db,
                run_id=parent_run.id,
                owner_id=parent_run.owner_id,
                filename=f"map-subagents-{parent_run.id[:8]}.jsonl",
                text=jsonl_text,
                media_type="application/x-ndjson",
                settings=artifact_settings,
            )
            jsonl_artifact_id = str(saved["artifact_id"])
            jsonl_filename = str(saved["filename"])
        except ArtifactError:
            jsonl_artifact_id = None
            jsonl_filename = None

    preview_limit = 50
    return {
        "tool": MAP_SUBAGENTS_TOOL,
        "total": len(records),
        "succeeded": succeeded,
        "failed": failed,
        "valid_count": valid_count,
        "invalid_count": invalid_count,
        "jsonl_artifact_id": jsonl_artifact_id,
        "jsonl_filename": jsonl_filename,
        "records": records[:preview_limit],
        "truncated_records": len(records) > preview_limit,
    }


def format_delegation_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    """将 DELEGATION 中断恢复载荷格式化为工具返回 JSON 字符串。"""
    results_raw = resolution.get("results")
    results_list: list[Mapping[str, Any]] = results_raw if isinstance(results_raw, list) else []
    has_infra_or_cancel, all_failed_or_cancelled = _analyze_delivery_circuit_signals(results_list)
    circuit_tripped = bool(resolution.get("circuit_breaker_tripped")) or has_infra_or_cancel

    if payload.get("tool_name") == MAP_SUBAGENTS_TOOL and isinstance(resolution.get("map_summary"), Mapping):
        summary = dict(resolution["map_summary"])
        if circuit_tripped:
            summary["is_error"] = bool(resolution.get("is_error", all_failed_or_cancelled))
            summary["circuit_breaker_tripped"] = True
            summary["directive"] = DELEGATION_CIRCUIT_BREAKER_DIRECTIVE
        return json.dumps(summary, ensure_ascii=False)
    if not isinstance(results := resolution.get("results"), list):
        return json.dumps(resolution, ensure_ascii=False)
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


def render_map_item_instruction(
    template: str,
    item: dict[str, Any] | str,
    index: int,
    *,
    output_schema: Mapping[str, Any] | None = None,
    passed_artifacts: Sequence[Any] = (),
) -> str:
    """渲染批处理单条目的子代理执行指令（支持 {item}/{index}/字典键占位符与 Schema 强约束）。"""
    item_str = item if isinstance(item, str) else json.dumps(item, ensure_ascii=False)
    mapping: dict[str, str] = {"item": item_str, "index": str(index)}
    if isinstance(item, dict):
        for k, v in item.items():
            if isinstance(k, str):
                mapping[k] = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)

    used_item_ref = False

    def _sub(match: re.Match[str]) -> str:
        nonlocal used_item_ref
        key = match.group(1)
        if key in mapping:
            if key != "index":
                used_item_ref = True
            return mapping[key]
        return match.group(0)

    rendered = _TEMPLATE_PLACEHOLDER_RE.sub(_sub, template)
    parts = [f"批处理条目 #{index + 1} 执行指令：\n{rendered}"]
    if not used_item_ref:
        parts.append(f"当前条目数据：\n{item_str}")
    if passed_artifacts:
        names = "、".join(f"/input/{getattr(a, 'filename', 'file')} (artifact_id={getattr(a, 'id', '')})" for a in passed_artifacts)
        parts.append(f"本条目直通输入产物：{names}")
    if output_schema is not None:
        parts.append(
            "输出格式强约束：请仅输出一个严格符合以下 JSON Schema 的合法 JSON 对象，不要包含额外解释性前后缀：\n"
            + json.dumps(output_schema, ensure_ascii=False)
        )
    rendered_text = "\n\n".join(parts)
    if len(rendered_text) > MAX_CHILD_INPUT_CHARS:
        raise ValueError(
            f"批处理条目 #{index + 1} 渲染后的子代理指令长度（{len(rendered_text)} 字符）超过上限（{MAX_CHILD_INPUT_CHARS} 字符），拒绝静默截断"
        )
    return rendered_text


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
                            "若属于同构确定性大批量任务（如多章节写作、批量文件处理），"
                            "请直接单次调用 map_subagents 提交全部条目由服务端自动滑动窗口执行，无需手动翻页；"
                            f"若属于异构探索型任务，请拆分为不超过 {max_wave} 个子任务的波次推进。"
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
        f"委派一个或多个子代理并行执行独立异构/探索型子任务（专职 agent_id 或临时子代理；单次最多 {max_wave} 个，"
        "若属于大批量同构确定性任务请直接调用 map_subagents 由服务端滑动窗口执行；"
        "agent_id / role / task / instruction / plan_item_id / input_artifact_ids / output_schema / model_tier 均属于 tasks[i] 字段，禁止放顶层）。"
        "分析型/无代码执行默认 readonly，生成型/写任务默认 isolated，仅显式请求共享写入时传 shared；支持 wait='all'|'any' 与 background=True 后台反应式唤醒。"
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


def build_map_subagents_tool(
    context: ToolContext,
    *,
    deps: SubagentToolDeps,
    allowed_agent_ids: frozenset[int] | None,
    allow_ad_hoc: bool,
) -> Tool[Any]:
    async def map_subagents(ctx: ToolContext, args: dict[str, Any]) -> str:
        items: list[dict[str, Any] | str] = args["items"]
        template: str = str(args["instruction_template"])
        role: str = str(args.get("role") or "batch_worker").strip() or "batch_worker"
        target_agent_id: int | None = args.get("agent_id")
        model_tier: str = str(args.get("model_tier") or "fast")
        enable_code_execution: bool = bool(args.get("enable_code_execution", False))
        requested_ws_raw = args.get("workspace_mode", AgentWorkspaceMode.READONLY)
        requested_ws_mode = (
            requested_ws_raw
            if isinstance(requested_ws_raw, AgentWorkspaceMode)
            else AgentWorkspaceMode(str(requested_ws_raw or AgentWorkspaceMode.READONLY.value))
        )
        output_schema: dict[str, Any] | None = args.get("output_schema")
        artifact_ids_by_item: list[list[str]] | None = args.get("input_artifact_ids_by_item")
        raw_plan_item_id = args.get("plan_item_id")
        map_plan_item_id: str | None = (
            raw_plan_item_id.strip() if isinstance(raw_plan_item_id, str) and raw_plan_item_id.strip() else None
        )

        if output_schema is not None:
            try:
                jsonschema.Draft202012Validator.check_schema(output_schema)
            except jsonschema.SchemaError as exc:
                raise ModelRetry(f"output_schema 不是合法的 JSON Schema：{exc.message}") from None

        seed = ctx.runtime.tool_call_id or json.dumps(
            {
                "items": items,
                "template": template,
                "role": role,
                "agent_id": target_agent_id,
                "model_tier": model_tier,
                "enable_code_execution": enable_code_execution,
                "workspace_mode": requested_ws_mode.value,
                "output_schema": output_schema,
            },
            sort_keys=True,
            ensure_ascii=False,
        )
        request_keys = [f"map:{ctx.run_id}:{sha256(seed.encode('utf-8')).hexdigest()[:24]}:{i}" for i in range(len(items))]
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
                    error_detail="当前主运行已失效或不允许发起批处理委派",
                )
                assert actor is not None
                circuit_reason = await deps.evaluate_delegation_circuit_breaker(db, parent)
                if circuit_reason is None:
                    max_map = max(1, int(ctx.settings.run.max_map_items_per_call))
                    if len(items) > max_map:
                        raise ModelRetry(
                            f"单次 map_subagents 最多处理 {max_map} 条目（本次传入 {len(items)} 条）。"
                            f"请将条目分批（每批不超过 {max_map} 条）逐批执行。"
                        )
                    await _enforce_subagent_quotas(
                        db,
                        parent,
                        requested_count=len(items),
                        run_settings=ctx.settings.run,
                        same_container_clause=deps.same_run_container_clause,
                        delegation_limits=limits,
                    )
                    if parent.space_id is not None and requested_ws_mode == AgentWorkspaceMode.SHARED:
                        raise ModelRetry("协作空间内的批处理子代理不允许使用 shared 共享工作区，请使用 readonly 或 isolated")
                    bump_session_id, bump_project_id = parent.session_id, parent.project_id
                    specialist: AgentConfig | None = None
                    specialist_card: dict[str, Any] | None = None
                    if target_agent_id is not None:
                        if allowed_agent_ids is not None and target_agent_id not in allowed_agent_ids:
                            raise ModelRetry(f"专职 Agent ID #{target_agent_id} 不在本轮授权范围内")
                        if parent.agent_id is not None and parent.agent_id == target_agent_id:
                            raise ModelRetry("不能将批处理任务委派给当前正在执行的 Agent 自身")
                        specialist, specialist_card = await deps.load_valid_specialist(
                            db,
                            target_agent_id,
                            actor.id,
                            skip_invoke_check=(parent.space_id is not None),
                        )
                    elif not allow_ad_hoc:
                        raise ModelRetry("当前轮次禁止派生临时动态子代理，请显式指定 agent_id")

                    parent_msg, atts = await load_run_user_message_and_attachments(db, parent.id)
                    del parent_msg
                    art_ids, ctx_ids = [a.artifact_id for a in atts], {a.artifact_id for a in atts if a.included_in_context}
                    try:
                        base_arts = (
                            await load_accessible_artifacts_by_ids(db, actor.id, art_ids)
                            if (art_ids and parent.space_id is not None)
                            else (await uploaded_artifacts(db, actor.id, art_ids) if art_ids else [])
                        )
                    except (CustomException, ArtifactError) as exc:
                        raise ModelRetry(str(exc.detail if isinstance(exc, CustomException) else exc)) from None

                    is_space = parent.space_id is not None
                    tier_model_cache: dict[tuple[int, str, int | None, str | None, bool], tuple[Any, str | None]] = {}
                    for idx, entry in enumerate(items):
                        item_art_ids = artifact_ids_by_item[idx] if artifact_ids_by_item is not None else None
                        child_arts, passed_extra = await deps.resolve_child_input_artifacts(
                            db,
                            parent=parent,
                            actor_id=actor.id,
                            explicit_ids=item_art_ids,
                            base_artifacts=base_arts,
                        )
                        try:
                            rendered_input = render_map_item_instruction(
                                template,
                                entry,
                                idx,
                                output_schema=output_schema,
                                passed_artifacts=passed_extra,
                            )
                            if specialist is not None and specialist_card is not None:
                                mode = deps.resolve_child_workspace_mode(
                                    is_specialist=True,
                                    card_workspace_mode=specialist_card["workspace_mode"],
                                    specialist_name=specialist.name,
                                    requested_mode=requested_ws_mode,
                                    is_space=is_space,
                                )
                                child = await deps.spawn_child_run(
                                    db,
                                    parent=parent,
                                    actor_id=actor.id,
                                    actor_name=actor.username,
                                    text_input=rendered_input,
                                    request_key=request_keys[idx],
                                    workspace_mode=mode,
                                    trigger_source=RunTriggerSource.DELEGATION.value,
                                    execution_mode=RunExecutionMode.SYNC.value,
                                    thread_id=None,
                                    artifacts=child_arts,
                                    context_ids=ctx_ids,
                                    require_mcp_approval=None,
                                    mcp_settings=ctx.settings.mcp,
                                    run_settings=ctx.settings.run,
                                    model_tier=model_tier,
                                    tier_model_cache=tier_model_cache,
                                    max_delegation_depth_override=limits.max_depth,
                                    specialist=specialist,
                                    display_name=f"{specialist.name} #{idx + 1}",
                                )
                            else:
                                mode = requested_ws_mode.value
                                caps = [
                                    c
                                    for c in (parent.agent_builtin_capabilities or ())
                                    if c != BuiltinCapability.SUBAGENT_DELEGATION.value
                                    and (enable_code_execution or c != BuiltinCapability.CODE_EXECUTION.value)
                                ]
                                prompt = f"你的角色：{role}\n\n{AD_HOC_SUBAGENT_DEFAULT_PROMPT}"
                                prompt = deps.append_readonly_workspace_note(prompt) if mode == AgentWorkspaceMode.READONLY.value else prompt
                                child = await deps.spawn_child_run(
                                    db,
                                    parent=parent,
                                    actor_id=actor.id,
                                    actor_name=actor.username,
                                    text_input=rendered_input,
                                    request_key=request_keys[idx],
                                    workspace_mode=mode,
                                    trigger_source=RunTriggerSource.DELEGATION.value,
                                    execution_mode=RunExecutionMode.SYNC.value,
                                    thread_id=None,
                                    artifacts=child_arts,
                                    context_ids=ctx_ids,
                                    require_mcp_approval=None,
                                    mcp_settings=ctx.settings.mcp,
                                    run_settings=ctx.settings.run,
                                    model_tier=model_tier,
                                    tier_model_cache=tier_model_cache,
                                    max_delegation_depth_override=limits.max_depth,
                                    source_run=parent,
                                    adhoc_prompt=prompt,
                                    adhoc_caps=caps,
                                    display_name=f"{role} #{idx + 1}",
                                )
                        except (ValueError, RunConflictError, CustomException) as exc:
                            raise ModelRetry(f"批处理派生第 {idx + 1} 项子代理失败：{exc.detail if isinstance(exc, CustomException) else exc}") from None
                        queue_run_notification(db, child.id)
                        dispatched.append(child)
                    await deps.link_subagent_runs_to_parent_task_list(
                        db,
                        parent,
                        [(child.id, map_plan_item_id, child.display_name or role) for child in dispatched],
                    )
                    if deps.register_wait_dependencies is not None:
                        try:
                            await deps.register_wait_dependencies(db, parent.id, [c.id for c in dispatched])
                        except ValueError as exc:
                            raise ModelRetry(str(exc)) from None
                    queue_worker_wakeup(db, "subagent_map_queued")
                    created_new = True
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
        child_ids = [c.id for c in dispatched]
        receipt = _record_deferred_delegation_receipt(ctx, child_ids, tool_name=MAP_SUBAGENTS_TOOL)
        raise defer_delegation(
            child_ids,
            "all",
            ctx.runtime.tool_call_id,
            tool_name=MAP_SUBAGENTS_TOOL,
            map_config={
                "output_schema": output_schema,
                "item_count": len(items),
                "role": role,
            },
            side_effect_receipt=receipt,
        )

    max_map = max(1, int(context.settings.run.max_map_items_per_call))
    max_parallel = max(1, int(context.settings.run.max_parallel_subagents))
    desc = (
        f"确定性批处理编排工具：单次最多提交 {max_map} 条确定性同构任务，"
        f"服务端自动按会话并发槽位（{max_parallel}）滑动窗口流控执行并在全部完成后一次性汇总返回，无需手动分批翻页；"
        "默认 fast 模型、readonly 工作区且不启用代码执行沙箱（写任务请使用 isolated，仅显式协作共享写入时传 workspace_mode='shared'），"
        "支持按 output_schema 自动校验并生成结构化 JSONL 交付物。"
    )
    return make_native_tool(
        name=MAP_SUBAGENTS_TOOL,
        description=desc,
        handler=map_subagents,
        args_model=_map_args_model(max_map),
        base_context=context,
    )


def _cat(n: str, d: str, desc: str) -> ToolCatalogEntry:
    return ToolCatalogEntry(n, d, desc, "capability", BuiltinCapability.SUBAGENT_DELEGATION.value, "delegation")


DELEGATE_ENTRY = _cat(DELEGATE_TO_AGENT_TOOL, "委派子代理", "委派专职 Agent 或全能力临时子代理并行执行独立子任务（支持产物直通、模型分档与 wait='any'）。")
AWAIT_ENTRY = _cat(AWAIT_SUBAGENTS_TOOL, "等待子代理结果", "等待或立即回收后台/并发子代理结果，支持 wait='all' 与 'any'。")
SEND_ENTRY = _cat(SEND_MESSAGE_TO_SUBAGENT_TOOL, "续接子代理对话", "向已结束的子代理发送追问或下一阶段指令（支持挂载新产物），复用其记忆与工作区。")
CANCEL_ENTRY = _cat(CANCEL_SUBAGENT_TOOL, "取消子代理任务", "主动取消同会话中指定 run_id 的活动子代理。")
MAP_ENTRY = _cat(MAP_SUBAGENTS_TOOL, "批量映射子代理", "对大批量条目确定性派发子代理执行并自动按 Schema 校验汇总为 JSONL 交付物。")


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
        max_map_items = max(1, int(run_settings.max_map_items_per_call))
        max_parallel = max(1, int(run_settings.max_parallel_subagents))
        frag = self._deps.build_delegation_prompt_fragment(
            prompt_roster,
            allow_ad_hoc=allow_ad_hoc,
            mentioned_agent_ids=mentioned,
            max_wave_size=max_wave_size,
            max_map_items=max_map_items,
            max_parallel=max_parallel,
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


class SubagentMapToolSource:
    """确定性批处理子代理编排工具源（与交互式委派共享权限与名册边界）。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (MAP_ENTRY,)

    def __init__(self, deps: SubagentToolDeps) -> None:
        self._deps = deps

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: Any) -> Sequence[ToolSpec]:
        resolved = await self._deps.resolve_delegation_scope(db, run, context=context)
        if resolved is None:
            return ()
        _roster, allowed_ids, _mentioned, allow_ad_hoc = resolved
        deps = self._deps
        return (
            make_delegation_spec(
                run.id,
                MAP_ENTRY,
                lambda tc: build_map_subagents_tool(tc, deps=deps, allowed_agent_ids=allowed_ids, allow_ad_hoc=allow_ad_hoc),
                run=run,
                facts=getattr(context, "policy_facts", None),
                access_tier=getattr(context, "access_tier", None),
                effect=ToolEffect.WRITE,
                action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
            ),
        )
