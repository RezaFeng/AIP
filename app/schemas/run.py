# -*- coding: utf-8 -*-
"""运行生命周期、执行追踪 Span、中断处置、事件快照与平台统计接口契约（v2）。"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode, UpstreamRetryOperation
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunCallFailure,
    RunCallKind,
    RunCallStatus,
    RunDiagnosticPhase,
    RunDiagnosticReason,
    RunModelAttemptStatus,
    RunState,
)
from app.core.enums.tool import SessionApprovalScope
from app.core.http import UtcDatetime
from app.schemas.artifact import ArtifactReferenceOut, GeneratedArtifactReferenceOut
from app.schemas.task_list import TaskListSnapshotOut


class RunMetricsOut(BaseModel):
    prompt_version: int | None = Field(default=None, description="本轮系统指令版本，历史快照为空", examples=[1, None])
    context_budget: dict | None = Field(default=None, description="最后完整模型请求的脱敏预算分解", examples=[None])
    elapsed_ms: int | None = Field(default=None, ge=0, description="从提交到终态的毫秒数，包含排队和审批；运行中为空", examples=[12340])
    total_tokens: int | None = Field(default=None, ge=0, description="累计已报告 Token，未知时为空", examples=[1250])


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="使用的模型 ID", examples=[1])
    agent_id: int | None = Field(description="关联的智能体 ID", examples=[1])
    session_id: str | None = Field(description="关联的会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    parent_run_id: str | None = Field(default=None, description="发起委派的父运行 ID", examples=[None])
    display_name: str | None = Field(default=None, description="运行时展示名称（如子代理角色或任务名）", examples=[None])
    run_kind: Literal["main", "subagent"] = Field(default="main", description="运行角色：main 主运行或 subagent 委派子代理", examples=["main"])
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
    context_budget: dict | None = Field(default=None, description="最后模型请求的近似 Token、字节及组件占用分解", examples=[None])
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


class RunSnapshotOut(BaseModel):
    run_id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(description="关联智能体 ID", examples=[1])
    agent_config_version: int | None = Field(description="提交时智能体配置版本", examples=[2])
    prompt_version: int | None = Field(description="提交时修订号", examples=[2])
    system_prompt: str | None = Field(description="提交时冻结的系统指令原文", examples=["你是专业助手"])
    model_id: int | None = Field(description="提交时使用的模型 ID", examples=[1])
    thinking_mode: ModelThinkingMode = Field(description="提交时思考模式", examples=["auto"])
    builtin_capabilities: list[str] = Field(default_factory=list, description="提交时内置能力列表", examples=[["code_execution"]])
    created_at: UtcDatetime = Field(description="快照创建时间（UTC）", examples=["2026-10-22T14:00:00Z"])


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

    action_id: str = Field(min_length=1, max_length=128, description="待审批动作 ID", examples=["act-1"])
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


class RunCallOut(BaseModel):
    call_id: str = Field(description="本轮调用关联 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    kind: RunCallKind = Field(description="调用类型", examples=["skill"])
    name: str = Field(description="公开调用名称", examples=["travel-policy@v1"])
    status: RunCallStatus = Field(description="单次调用状态", examples=["succeeded"])
    sequence: int = Field(description="本次调用首次公开事件的序号", examples=[3])
    task_id: str | None = Field(default=None, min_length=1, max_length=32, description="所属任务步骤 ID", examples=["step-1"])
    started_at: UtcDatetime | None = Field(default=None, description="开始时间（UTC）", examples=["2026-11-11T13:00:00Z"])
    finished_at: UtcDatetime | None = Field(default=None, description="结束时间（UTC）", examples=["2026-11-11T13:00:01Z"])
    elapsed_ms: int | None = Field(default=None, ge=0, description="耗时毫秒数", examples=[1000])
    failure_code: RunCallFailure | None = Field(default=None, description="受控失败原因码", examples=["tool_timeout"])
    failure_reason: str | None = Field(default=None, description="可安全展示的失败原因", examples=["调用超过单次执行时限。"])


class RunSpanOut(BaseModel):
    span_id: str = Field(description="追踪 Span 唯一标识", examples=["model:3"])
    kind: Literal["model", "tool", "mcp", "skill", "plan", "subagent"] = Field(description="Span 类别", examples=["model"])
    name: str = Field(description="Span 展示名称", examples=["chat"])
    status: str = Field(description="执行状态", examples=["succeeded"])
    sequence: int = Field(description="起始事件序号（用于排序与游标）", examples=[3])
    started_at: UtcDatetime | None = Field(default=None, description="开始时间（UTC）", examples=["2026-12-04T07:20:30Z"])
    finished_at: UtcDatetime | None = Field(default=None, description="结束时间（UTC）", examples=["2026-12-04T07:20:31Z"])
    elapsed_ms: int | None = Field(default=None, ge=0, description="耗时毫秒数", examples=[640])
    task_id: str | None = Field(default=None, description="关联任务步骤 ID", examples=["step-1", None])
    model_id: int | None = Field(default=None, description="模型调用对应的模型 ID", examples=[1, None])
    operation: UpstreamRetryOperation | None = Field(default=None, description="模型请求操作类型", examples=["chat", None])
    input_tokens: int | None = Field(default=None, description="输入 Token 数", examples=[200, None])
    output_tokens: int | None = Field(default=None, description="输出 Token 数", examples=[45, None])
    total_tokens: int | None = Field(default=None, description="总 Token 数", examples=[245, None])
    upstream_status_code: int | None = Field(default=None, description="上游 HTTP 状态码", examples=[200, None])
    child_run_id: str | None = Field(default=None, description="子代理 Span 对应的子运行 ID", examples=[None])
    failure_code: str | None = Field(default=None, description="脱敏失败原因码", examples=[None])
    failure_reason: str | None = Field(default=None, description="脱敏失败原因说明", examples=[None])


class RunSpanPageOut(BaseModel):
    items: list[RunSpanOut] = Field(description="当前页执行追踪 Span 列表", examples=[[]])
    next_cursor: str | None = Field(default=None, description="下一页游标", examples=["10", None])
    has_more: bool = Field(default=False, description="是否存在更多 Span", examples=[False])
    model_call_count: int = Field(default=0, ge=0, description="本轮计入预算的模型请求总数", examples=[1])


class RunEventOut(BaseModel):
    sequence: int = Field(description="Run 内单调递增事件序号", examples=[1])
    event_type: str = Field(description="事件类型", examples=["state"])
    state: str | None = Field(default=None, description="状态跃迁后的运行状态", examples=["running", None])
    content: str | None = Field(default=None, description="文本或思考增量内容", examples=[None])
    tool_name: str | None = Field(default=None, description="关联工具名称", examples=[None])
    tool_call_id: str | None = Field(default=None, description="关联工具调用 ID", examples=[None])
    artifact_id: str | None = Field(default=None, description="关联产物 ID", examples=[None])
    failure_code: str | None = Field(default=None, description="脱敏故障码", examples=[None])
    details: dict[str, Any] | None = Field(default=None, description="结构化扩展明细", examples=[None])
    created_at: UtcDatetime = Field(description="事件落盘时间（UTC）", examples=["2026-12-04T07:20:30Z"])


class RunEventPageOut(BaseModel):
    items: list[RunEventOut] = Field(description="当前页持久化事件", examples=[[]])
    next_cursor: str | None = Field(default=None, description="下一页事件游标", examples=["50", None])
    has_more: bool = Field(default=False, description="是否存在更多事件", examples=[False])
    latest_sequence: int = Field(ge=0, description="当前 Run 最新源事件序号", examples=[12])
    through: int = Field(ge=0, description="本次快照固定上界序号", examples=[12])


class AgUiSnapshotOut(BaseModel):
    run: RunOut = Field(description="运行当前状态概要", examples=[{}])
    resources_complete: bool = Field(default=True, description="资源引用是否完整", examples=[True])
    events: list[dict[str, Any]] = Field(default_factory=list, description="AG-UI 1.0 线事件帧列表", examples=[[]])
    next_after: int = Field(ge=0, description="下一页 AG-UI 线游标", examples=[10])
    latest_sequence: int = Field(ge=0, description="快照最新 AG-UI 线序号", examples=[10])
    through: int = Field(ge=0, description="固定源事件上界", examples=[12])
    has_more: bool = Field(default=False, description="是否还有更多 AG-UI 事件帧", examples=[False])


class RunMessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    role: MessageRole = Field(description="消息角色", examples=["assistant"])
    content: str = Field(description="用户输入或最终可见回答", examples=["你好，我可以帮助你。"])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="消息创建时间（UTC）", examples=["2026-10-22T14:00:00Z"])
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="用户消息引用的上传文件", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="助手消息关联的生成产物", examples=[[]])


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


class RunDiagnosticsOut(BaseModel):
    phase: RunDiagnosticPhase = Field(description="当前可确认的诊断阶段", examples=["waiting_for_model", "unknown"])
    reason_code: RunDiagnosticReason | None = Field(description="可确认的诊断原因", examples=[None, "insufficient_evidence"])
    observed_at: UtcDatetime = Field(description="服务端采样时间（UTC）", examples=["2026-12-01T01:30:18Z"])
    phase_started_at: UtcDatetime | None = Field(description="当前阶段的已证实起点（UTC）", examples=["2026-12-01T01:30:06Z", None])
    queue_wait_ms: int | None = Field(ge=0, description="排队毫秒数，证据缺失时为空", examples=[3000, None])


class RunDetailOut(RunOut):
    diagnostics: RunDiagnosticsOut = Field(
        description="运行详情附带的诊断快照",
        examples=[
            {
                "phase": "waiting_for_model",
                "reason_code": None,
                "observed_at": "2026-12-01T01:30:18Z",
                "phase_started_at": "2026-12-01T01:30:06Z",
                "queue_wait_ms": 3000,
            },
        ],
    )


class WorkerStatusOut(BaseModel):
    worker_available: bool = Field(description="是否有心跳未过期且未排空的可用执行器", examples=[True])
    active_workers: int = Field(ge=0, description="心跳未过期且可接新任务的执行器数量", examples=[1])
    draining_workers: int = Field(default=0, ge=0, description="正在优雅排空等待存量任务完成的执行器数量", examples=[0])
    active_runs: int = Field(default=0, ge=0, description="集群活跃执行器当前正在执行的运行总数", examples=[3])
    total_concurrency: int = Field(default=0, ge=0, description="集群可接新执行器的并发槽位总上限", examples=[10])
    latest_heartbeat_at: UtcDatetime | None = Field(description="最近一次执行器心跳时间（UTC）", examples=["2026-10-23T02:00:00Z"])
    queued_runs: int = Field(ge=0, description="等待执行的运行数量", examples=[2])
    oldest_queued_seconds: int | None = Field(description="最早排队运行已等待的秒数", examples=[35])
    expired_running_runs: int = Field(ge=0, description="租约已过期但尚未回收的运行数量", examples=[0])
    window_started_at: UtcDatetime = Field(description="统计窗口起点（UTC）", examples=["2026-12-01T01:15:00Z"])
    window_ended_at: UtcDatetime = Field(description="统计窗口终点（UTC）", examples=["2026-12-01T01:30:00Z"])
    run_failure_rate: float | None = Field(ge=0, le=1, description="失败及超时占比，无样本时为空", examples=[0.25, None])
    run_sample_count: int = Field(ge=0, description="统计窗口内有效终态运行数", examples=[12])
    avg_tool_duration_ms: float | None = Field(ge=0, description="工具平均耗时（毫秒）", examples=[123.5, None])
    tool_sample_count: int = Field(ge=0, description="统计窗口内工具调用数", examples=[8])


class RunModelCallOut(BaseModel):
    sequence: int = Field(description="模型尝试起始事件序号", examples=[3])
    model_id: int | None = Field(description="模型目录 ID", examples=[1, None])
    operation: UpstreamRetryOperation | None = Field(description="模型请求类型", examples=["chat", "summary", None])
    started_at: UtcDatetime = Field(description="尝试开始时间（UTC）", examples=["2026-12-04T07:20:30Z"])
    finished_at: UtcDatetime | None = Field(description="尝试结束时间（UTC）", examples=["2026-12-04T07:20:31Z", None])
    status: RunModelAttemptStatus = Field(description="尝试状态", examples=["succeeded", "unknown"])
    elapsed_ms: int | None = Field(description="尝试耗时毫秒数", examples=[640, None])
    total_tokens: int | None = Field(description="Token 总量", examples=[245, None])
    input_tokens: int | None = Field(description="输入 Token 数", examples=[200, None])
    output_tokens: int | None = Field(description="输出 Token 数", examples=[45, None])
    failure_code: str | None = Field(description="脱敏失败原因码", examples=["model_error", None])
    upstream_status_code: int | None = Field(description="上游 HTTP 状态码", examples=[503, None])


class RunModelCallPage(BaseModel):
    items: list[RunModelCallOut] = Field(description="本页模型请求尝试", examples=[[]])
    model_call_count: int = Field(description="本轮已计入预算的模型请求次数", examples=[1])
    next_after: int | None = Field(description="下一页起始游标", examples=[3, None])


class PlatformRunOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    state: RunState = Field(description="运行当前状态", examples=["completed"])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="运行提交时间（UTC）", examples=["2026-12-04T07:20:30Z"])
    owned: bool = Field(description="该运行是否属于当前管理员", examples=[True])


class PlatformRunTotals(BaseModel):
    runs: int = Field(description="窗口内全部未删除的运行次数", examples=[1250])
    successes: int = Field(description="窗口内成功完成的运行次数", examples=[1000])
    eligible: int = Field(description="计入成功率分母的成功、失败和超时运行次数", examples=[1250])
    reported_tokens: int | None = Field(description="已报告的 Token 总量", examples=[125000, None])


class PlatformRunPage(BaseModel):
    window_started_at: UtcDatetime = Field(description="统计窗口开始时间（UTC）", examples=["2026-12-03T07:20:30Z"])
    window_ended_at: UtcDatetime = Field(description="统计窗口结束时间（UTC）", examples=["2026-12-04T07:20:30Z"])
    through: int = Field(description="固定窗口上界，Unix 毫秒时间戳", examples=[1796368830000])
    page: int = Field(ge=1, description="当前页码，从 1 开始", examples=[1])
    page_size: int = Field(ge=1, description="每页记录数量", examples=[20])
    total: int = Field(ge=0, description="符合当前状态筛选的运行次数", examples=[1250])
    totals: PlatformRunTotals = Field(
        description="窗口内平台运行统计汇总",
        examples=[{"runs": 1250, "successes": 1000, "eligible": 1250, "reported_tokens": 125000}],
    )
    items: list[PlatformRunOut] = Field(description="当前页平台运行记录", examples=[[]])


class AgUiCapabilitiesOut(BaseModel):
    """AG-UI 1.0 协议能力声明。"""

    model_config = ConfigDict(extra="allow")

    protocolVersion: str = Field(default="1.0", description="AG-UI 协议版本", examples=["1.0"])
    transport: dict[str, Any] = Field(default_factory=dict, description="传输层能力声明", examples=[{"streaming": True}])
    tools: dict[str, Any] = Field(default_factory=dict, description="工具调用能力声明", examples=[{"supported": True}])
    reasoning: dict[str, Any] = Field(default_factory=dict, description="思考流能力声明", examples=[{"supported": True}])
    humanInTheLoop: dict[str, Any] = Field(default_factory=dict, description="人工中断能力声明", examples=[{"supported": True}])
    custom: dict[str, Any] = Field(default_factory=dict, description="Y-Point 扩展能力声明", examples=[{}])
