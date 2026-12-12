# -*- coding: utf-8 -*-
"""运行生命周期、中断处置与 AG-UI 能力契约（v2）。"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.enums.tool import SessionApprovalScope
from app.core.http import UtcDatetime
from app.schemas.task_list import TaskListSnapshotOut


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="使用的模型 ID", examples=[1])
    agent_id: int | None = Field(description="关联的智能体 ID", examples=[1])
    session_id: str | None = Field(description="关联的会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    parent_run_id: str | None = Field(default=None, description="发起委派的父运行 ID", examples=[None])
    display_name: str | None = Field(default=None, description="运行时展示名称（如子代理角色或任务名）", examples=[None])
    run_kind: Literal["main", "subagent"] = Field(default="main", description="运行角色：main 主运行或 subagent 委派子代理", examples=["main"])
    trigger_source: RunTriggerSource = Field(
        default=RunTriggerSource.USER,
        description="运行发起源：user 主会话输入、delegation 主控委派、user_direct 用户直聊子代理",
        examples=["user"],
    )
    execution_mode: RunExecutionMode = Field(default=RunExecutionMode.SYNC, description="执行编排模式（sync 同步或 background 后台异步）", examples=["sync"])
    interrupt_kind: InterruptKind | None = Field(default=None, description="当前挂起的中断类型；非中断态为空", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="当前挂起的中断 ID；非中断态为空", examples=[None])
    agent_config_version: int | None = Field(description="提交时的智能体配置版本", examples=[1])
    prompt_version: int | None = Field(default=None, description="提交时修订号", examples=[1, None])
    agent_thinking_mode: ModelThinkingMode = Field(description="提交时模型思考模式快照", examples=["auto"])
    agent_builtin_capabilities: list[str] = Field(default_factory=list, description="提交时固定的平台内置能力快照", examples=[["code_execution"]])
    workspace_mode: AgentWorkspaceMode = Field(
        default=AgentWorkspaceMode.SHARED,
        description="工作区权限与隔离模式（shared 共享、readonly 只读、isolated 独立隔离）",
        examples=["shared", "readonly", "isolated"],
    )
    model_timeout_seconds: int | None = Field(description="单次模型生成最长秒数；null 不设置平台倒计时", examples=[60, None])
    tool_timeout_seconds: int = Field(description="单次工具执行最长秒数", examples=[30])
    max_queue_wait_seconds: int | None = Field(description="排队等待最长秒数", examples=[300])
    queue_expires_at: UtcDatetime | None = Field(description="排队等待截止时间（UTC）", examples=["2026-10-22T14:05:00Z"])
    max_model_calls: int | None = Field(description="本次运行的模型调用次数上限", examples=[3])
    model_call_count: int = Field(description="本次运行已开始的模型调用次数", examples=[1])
    max_total_tokens: int | None = Field(description="本次运行上游报告的总 Token 上限", examples=[10000])
    reported_total_tokens: int = Field(description="本次运行上游已报告的总 Token 数", examples=[1250])
    require_mcp_approval: bool = Field(default=False, description="本轮使用者是否要求全部 MCP 调用审批", examples=[False])
    max_tool_calls: int | None = Field(description="本次运行的工具调用次数上限", examples=[5])
    tool_call_count: int = Field(description="本次运行已开始的工具调用次数", examples=[2])
    thread_id: str = Field(description="检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    state: RunState = Field(description="运行状态", examples=["queued"])
    version: int = Field(default=0, ge=0, description="运行乐观锁版本号", examples=[1])
    event_seq: int = Field(description="最新事件序号", examples=[1])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="运行期动态任务清单最新快照", examples=[None])
    failure_code: str | None = Field(description="脱敏故障类别", examples=["model_error"])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-22T14:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-10-22T14:00:00Z"])

    @classmethod
    def from_run(
        cls,
        run: object,
        event_seq: int,
        *,
        interrupt_kind: InterruptKind | str | None = None,
        pending_interrupt_id: str | None = None,
    ) -> "RunOut":
        derived = {"event_seq", "run_kind", "interrupt_kind", "pending_interrupt_id", "created_at", "updated_at"}
        payload = {field: getattr(run, field) for field in cls.model_fields if field not in derived}
        payload["event_seq"] = event_seq
        payload["run_kind"] = "subagent" if getattr(run, "parent_run_id", None) else "main"
        payload["interrupt_kind"] = interrupt_kind
        payload["pending_interrupt_id"] = pending_interrupt_id
        payload["create_time"] = getattr(run, "create_time")
        payload["update_time"] = getattr(run, "update_time")
        return cls.model_validate(payload)


class RunPageOut(BaseModel):
    items: list[RunOut] = Field(description="当前页运行列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的运行总数", examples=[10])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class RunSteerIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(
        min_length=1,
        max_length=32768,
        description="运行中途追加的用户引导或纠偏指令正文",
        examples=["请重点核对 2026 年 Q4 华东区数据"],
    )


class RunSteerOut(BaseModel):
    id: str = Field(description="引导消息唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="目标运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    content: str = Field(description="引导指令正文", examples=["请重点核对 2026 年 Q4 华东区数据"])
    created_at: str = Field(description="引导消息入队时间戳", examples=["2026-12-10T22:00:00+08:00"])
    pending_count: int = Field(default=1, ge=1, description="当前待注入引导队列长度", examples=[1])
    state: RunState = Field(description="运行当前状态", examples=["running"])


class RunInterruptActionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    call_id: str = Field(min_length=1, max_length=128, description="待审批工具调用 ID", examples=["call_abc123"])
    decision: Literal["approve", "reject", "stop"] = Field(description="审批决定", examples=["approve"])


class ToolApprovalResolveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["tool_approval"] = Field(default="tool_approval", description="工具审批中断类型标识", examples=["tool_approval"])
    decision: Literal["approve", "reject", "reject_continue", "stop", "resolve"] = Field(description="审批处置决定", examples=["approve"])
    decisions: list[RunInterruptActionIn] | None = Field(default=None, description="逐项审批决定列表", examples=[None])
    scope: SessionApprovalScope = Field(default=SessionApprovalScope.ONCE, description="会话放行范围", examples=["once"])


class UserQuestionResolveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["user_question"] = Field(default="user_question", description="用户提问中断类型标识", examples=["user_question"])
    decision: Literal["answer", "stop", "reject"] = Field(description="提问处置决定", examples=["answer"])
    answer: dict[str, Any] | None = Field(default=None, description="结构化答复内容", examples=[{"selected": ["选项A"]}])


RunInterruptResolveIn = Annotated[
    ToolApprovalResolveIn | UserQuestionResolveIn,
    Field(discriminator="kind"),
]


class InterruptOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="中断请求 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    kind: InterruptKind = Field(default=InterruptKind.TOOL_APPROVAL, description="中断类型", examples=["tool_approval"])
    state: InterruptState = Field(description="中断状态", examples=["pending"])
    payload: dict = Field(description="按中断类型存储的结构化上下文载荷", examples=[{"tool_name": "query_db"}])
    resolution: dict | None = Field(default=None, description="用户提交的结构化处置结果", examples=[{"decision": "approve"}, None])
    allowed_scopes: list[SessionApprovalScope] = Field(
        default_factory=lambda: [SessionApprovalScope.ONCE],
        description="当前中断可选择的会话范围",
        examples=[["once"]],
    )
    expires_at: UtcDatetime | None = Field(default=None, description="中断到期时间（UTC），空值表示无超时倒计时", examples=[None])
    resolved_at: UtcDatetime | None = Field(default=None, description="中断处置时间（UTC）", examples=["2026-10-22T14:30:00Z"])
    created_at: UtcDatetime | None = Field(default=None, validation_alias="create_time", description="中断创建时间（UTC）", examples=["2026-10-22T14:00:00Z"])


class AgUiCapabilitiesOut(BaseModel):
    """AG-UI 1.0 协议能力声明。"""

    model_config = ConfigDict(extra="allow")

    protocolVersion: str = Field(default="1.0", description="AG-UI 协议版本", examples=["1.0"])
    transport: dict[str, Any] = Field(default_factory=dict, description="传输层能力声明", examples=[{"streaming": True}])
    tools: dict[str, Any] = Field(default_factory=dict, description="工具调用能力声明", examples=[{"supported": True}])
    reasoning: dict[str, Any] = Field(default_factory=dict, description="思考流能力声明", examples=[{"supported": True}])
    humanInTheLoop: dict[str, Any] = Field(default_factory=dict, description="人工中断能力声明", examples=[{"supported": True}])
    custom: dict[str, Any] = Field(default_factory=dict, description="Y-Point 扩展能力声明", examples=[{}])


class RunStepOut(BaseModel):
    """单次运行的步骤快照摘要。"""

    id: str = Field(description="步骤快照 ID（即检查点 ID）", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    step_index: int = Field(ge=0, description="运行内单调步骤序号", examples=[1])
    node_name: str = Field(description="产出该快照的运行节点名", examples=["model"])
    parent_checkpoint_id: str | None = Field(default=None, description="前驱步骤快照 ID", examples=[None])
    has_pending_interrupt: bool = Field(default=False, description="该步骤是否存在待处置中断", examples=[False])
    forkable: bool = Field(default=False, description="该步骤是否允许直接分叉出新会话", examples=[True])
    created_at: UtcDatetime = Field(description="步骤快照创建时间（UTC）", examples=["2026-12-12T10:00:00Z"])


class RunStepListOut(BaseModel):
    """单次运行的步骤快照清单。"""

    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    steps: list[RunStepOut] = Field(default_factory=list, description="按执行顺序排列的步骤快照列表", examples=[[]])


class RunEvalSampleOut(BaseModel):
    """从单次运行提取的提示词评测样本。"""

    agent_id: int | None = Field(default=None, description="关联的智能体 ID", examples=[1])
    source_run_id: str = Field(description="来源运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    question: str = Field(description="提取的用户输入问题正文", examples=["请总结本季度核心财务风险"])
    reference_answer: str | None = Field(default=None, description="提取的助手回答参考文本", examples=["本季度核心财务风险集中在应收账款回款周期拉长。"])
    expected_contains: str | None = Field(default=None, description="建议的期望包含关键词片段", examples=["本季度核心财务风险"])
