from datetime import datetime
from typing import Literal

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
from app.schemas.artifact import ArtifactReferenceOut, GeneratedArtifactReferenceOut
from app.schemas.task_list import TaskListSnapshotOut


class RunMetricsOut(BaseModel):

    prompt_version: int | None = Field(default=None, description="本轮系统指令版本，历史快照为空", examples=[1, None])
    context_budget: dict | None = Field(default=None, description="最后完整模型请求的脱敏预算分解", examples=[None])
    elapsed_ms: int | None = Field(default=None, ge=0, description="从提交到终态的毫秒数，包含排队和审批；运行中为空", examples=[12340])
    total_tokens: int | None = Field(default=None, ge=0, description="累计已报告 Token，可能不含失败请求或缺失用量的调用；未知时为空", examples=[1250])


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="使用的模型 ID", examples=[1])
    agent_id: int | None = Field(description="关联的智能体 ID", examples=[1])
    session_id: str | None = Field(description="关联的会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    parent_run_id: str | None = Field(default=None, description="发起委派的父运行 ID", examples=[None])
    display_name: str | None = Field(default=None, description="运行时展示名称（如子代理角色或任务名）", examples=[None])
    run_kind: Literal["main", "subagent"] = Field(default="main", description="运行角色：main 主运行或 subagent 委派子代理", examples=["main"])
    interrupt_kind: InterruptKind | None = Field(default=None, description="当前挂起的中断类型；非中断态为空", examples=[None])
    agent_config_version: int | None = Field(description="提交时的智能体配置版本", examples=[1])
    prompt_version: int | None = Field(default=None, description="提交时系统指令版本，旧运行仅有历史快照", examples=[1, None])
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
    queue_expires_at: datetime | None = Field(description="排队等待截止时间", examples=["2026-10-22T22:05:00"])
    max_model_calls: int | None = Field(description="本次运行的模型调用次数上限", examples=[3])
    model_call_count: int = Field(description="本次运行已开始的模型调用次数", examples=[1])
    max_total_tokens: int | None = Field(description="本次运行上游报告的总 Token 上限", examples=[10000])
    reported_total_tokens: int = Field(description="本次运行上游已报告的总 Token 数", examples=[1250])
    require_mcp_approval: bool = Field(default=False, description="本轮使用者是否要求全部 MCP 调用审批", examples=[False])
    max_tool_calls: int | None = Field(description="本次运行的工具调用次数上限", examples=[5])
    tool_call_count: int = Field(description="本次运行已开始的工具调用次数", examples=[2])
    thread_id: str = Field(description="检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    state: RunState = Field(description="运行状态", examples=["queued"])
    event_seq: int = Field(description="最新事件序号", examples=[1])
    context_budget: dict | None = Field(default=None, description="最后模型请求的近似 Token、字节及组件占用分解，不含正文", examples=[None])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="运行期动态任务清单最新快照", examples=[None])
    failure_code: str | None = Field(description="脱敏故障类别", examples=["model_error"])
    create_time: datetime = Field(description="创建时间", examples=["2026-10-22T22:00:00"])
    update_time: datetime = Field(description="更新时间", examples=["2026-10-22T22:00:00"])

    @classmethod
    def from_run(cls, run: object, event_seq: int, *, interrupt_kind: InterruptKind | str | None = None) -> "RunOut":
        derived = {"event_seq", "run_kind", "interrupt_kind"}
        payload = {field: getattr(run, field) for field in cls.model_fields if field not in derived}
        payload["event_seq"] = event_seq
        payload["run_kind"] = "subagent" if getattr(run, "parent_run_id", None) else "main"
        payload["interrupt_kind"] = interrupt_kind
        return cls.model_validate(payload)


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


class RunInterruptResolveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interrupt_id: str = Field(min_length=1, max_length=128, description="待处理中断 ID", examples=["int-1"])
    decision: Literal["approve", "reject", "reject_continue", "stop", "resolve", "answer"] = Field(description="中断处置决定", examples=["approve"])
    decisions: list[RunInterruptActionIn] | None = Field(default=None, description="逐项审批决定列表", examples=[None])
    answer: dict | None = Field(default=None, description="ask_user 结构化答复", examples=[None])
    scope: SessionApprovalScope = Field(default=SessionApprovalScope.ONCE, description="会话放行范围", examples=["once"])


class RunCallOut(BaseModel):
    call_id: str = Field(description="本轮调用关联 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    kind: RunCallKind = Field(description="调用类型", examples=["skill"])
    name: str = Field(description="公开调用名称", examples=["travel-policy@v1"])
    status: RunCallStatus = Field(description="单次调用状态，不等同于整轮运行状态", examples=["succeeded"])
    sequence: int = Field(description="本次调用首次公开事件的序号", examples=[3])
    task_id: str | None = Field(default=None, min_length=1, max_length=32, description="所属任务步骤 ID", examples=["step-1"])
    started_at: datetime | None = Field(default=None, description="收到调用开始事件的时间，未知时为空", examples=["2026-11-11T21:00:00"])
    finished_at: datetime | None = Field(default=None, description="收到调用完成或失败事件的时间，未知时为空", examples=["2026-11-11T21:00:01"])
    elapsed_ms: int | None = Field(default=None, ge=0, description="调用开始至完成或失败的毫秒数；缺少任一事件时为空", examples=[1000])
    failure_code: RunCallFailure | None = Field(default=None, description="受控失败原因码；旧记录可能为空", examples=["tool_timeout"])
    failure_reason: str | None = Field(default=None, description="可安全展示的失败原因，不包含异常原文或工具输入输出", examples=["调用超过单次执行时限。"])


class RunMessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    role: MessageRole = Field(description="消息角色", examples=["assistant"])
    content: str = Field(description="用户输入或最终可见回答", examples=["你好，我可以帮助你。"])
    create_time: datetime = Field(description="消息创建时间", examples=["2026-10-22T22:00:00"])
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="用户消息引用的上传文件", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="助手消息关联的生成产物", examples=[[]])


class InterruptOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str = Field(description="中断请求 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    kind: InterruptKind = Field(default=InterruptKind.TOOL_APPROVAL, description="中断类型", examples=["tool_approval"])
    state: InterruptState = Field(description="中断状态", examples=["pending"])
    payload: dict = Field(description="按中断类型存储的结构化上下文载荷", examples=[{"tool_name": "query_db"}])
    resolution: dict | None = Field(default=None, description="用户提交的结构化处置结果", examples=[{"decision": "approve"}, None])
    allowed_scopes: list[SessionApprovalScope] = Field(
        default_factory=lambda: [SessionApprovalScope.ONCE],
        description="当前中断可选择的会话范围，强制约束不可覆盖",
        examples=[["once"]],
    )
    expires_at: datetime | None = Field(description="中断到期时间，空值表示等待用户决定，无超时倒计时", examples=[None])
    resolved_at: datetime | None = Field(description="中断处置时间", examples=["2026-10-22T22:30:00"])


class RunDiagnosticsOut(BaseModel):

    phase: RunDiagnosticPhase = Field(description="当前可确认的诊断阶段", examples=["waiting_for_model", "unknown"])
    reason_code: RunDiagnosticReason | None = Field(description="可确认的诊断原因，终态原因使用运行原字段", examples=[None, "insufficient_evidence"])
    observed_at: datetime = Field(description="服务端采样时间，包含时区", examples=["2026-12-01T09:30:18+08:00"])
    phase_started_at: datetime | None = Field(description="当前阶段的已证实起点，未知时为空", examples=["2026-12-01T09:30:06+08:00", None])
    queue_wait_ms: int | None = Field(ge=0, description="已等待或已结束的排队毫秒数，证据缺失时为空", examples=[3000, None])


class RunDetailOut(RunOut):

    diagnostics: RunDiagnosticsOut = Field(
        description="仅运行详情附带的诊断快照",
        examples=[
            {
                "phase": "waiting_for_model",
                "reason_code": None,
                "observed_at": "2026-12-01T09:30:18+08:00",
                "phase_started_at": "2026-12-01T09:30:06+08:00",
                "queue_wait_ms": 3000,
            },
        ],
    )


class RunDetailResponse(BaseModel):

    code: int = Field(description="业务状态码", examples=[200])
    message: str = Field(description="业务状态说明", examples=["操作成功"])
    data: RunDetailOut = Field(description="当前用户有权访问的运行详情", examples=[{}])


class WorkerStatusOut(BaseModel):
    worker_available: bool = Field(description="是否有心跳未过期的执行器", examples=[True])
    active_workers: int = Field(ge=0, description="心跳未过期的执行器数量", examples=[1])
    latest_heartbeat_at: datetime | None = Field(description="最近一次执行器心跳时间", examples=["2026-10-23T10:00:00+08:00"])
    queued_runs: int = Field(ge=0, description="等待执行的运行数量", examples=[2])
    oldest_queued_seconds: int | None = Field(description="最早排队运行已等待的秒数", examples=[35])
    expired_running_runs: int = Field(ge=0, description="租约已过期但尚未回收的运行数量", examples=[0])
    window_started_at: datetime = Field(description="统计窗口起点（包含）", examples=["2026-12-01T09:15:00+08:00"])
    window_ended_at: datetime = Field(description="统计窗口终点（不包含）", examples=["2026-12-01T09:30:00+08:00"])
    run_failure_rate: float | None = Field(ge=0, le=1, description="失败及超时占有效终态运行的比例，无样本时为空", examples=[0.25, None])
    run_sample_count: int = Field(ge=0, description="统计窗口内去重的完成、失败和超时运行数", examples=[12])
    avg_tool_duration_ms: float | None = Field(ge=0, description="有完整起止证据的工具平均耗时（毫秒），无样本时为空", examples=[123.5, None])
    tool_sample_count: int = Field(ge=0, description="统计窗口内有完整起止证据的工具调用数", examples=[8])


class WorkerStatusResponse(BaseModel):

    code: int = Field(description="业务状态码", examples=[200])
    message: str = Field(description="业务状态说明", examples=["操作成功"])
    data: WorkerStatusOut = Field(description="队列、心跳及窗口汇总", examples=[{}])


class RunModelCallOut(BaseModel):

    sequence: int = Field(description="模型尝试起始事件序号", examples=[3])
    model_id: int | None = Field(description="模型目录 ID，历史记录可能为空", examples=[1, None])
    operation: UpstreamRetryOperation | None = Field(description="模型请求类型，历史尝试可能为空", examples=["chat", "summary", None])
    started_at: datetime = Field(description="平台记录的尝试开始时间", examples=["2026-12-04T15:20:30"])
    finished_at: datetime | None = Field(description="平台记录的尝试结束时间", examples=["2026-12-04T15:20:31", None])
    status: RunModelAttemptStatus = Field(description="尝试状态，缺少结果的旧尝试显示为未知", examples=["succeeded", "unknown"])
    elapsed_ms: int | None = Field(description="尝试耗时毫秒数，未记录时为空", examples=[640, None])
    total_tokens: int | None = Field(description="该次请求已报告的 Token 总量", examples=[245, None])
    input_tokens: int | None = Field(description="该次请求已报告的输入 Token 数", examples=[200, None])
    output_tokens: int | None = Field(description="该次请求已报告的输出 Token 数", examples=[45, None])
    failure_code: str | None = Field(description="脱敏的失败原因码", examples=["model_error", None])
    upstream_status_code: int | None = Field(description="上游响应的 HTTP 状态码，未记录时为空", examples=[503, None])


class RunModelCallPage(BaseModel):
    items: list[RunModelCallOut] = Field(description="本页模型请求尝试", examples=[[]])
    model_call_count: int = Field(description="本轮已计入预算的模型请求次数", examples=[1])
    next_after: int | None = Field(description="下一页起始游标，无后续记录时为空", examples=[3, None])


class RunModelCallResponse(BaseModel):
    code: int = Field(description="业务状态码", examples=[200])
    message: str = Field(description="业务状态说明", examples=["操作成功"])
    data: RunModelCallPage = Field(
        description="授权范围内的模型请求尝试及分页信息",
        examples=[
            {
                "items": [],
                "model_call_count": 0,
                "next_after": None,
            },
        ],
    )


class PlatformRunOut(BaseModel):

    id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    state: RunState = Field(description="运行当前状态", examples=["completed"])
    create_time: datetime = Field(description="运行提交时间", examples=["2026-12-04T15:20:30"])
    owned: bool = Field(description="该运行是否属于当前管理员", examples=[True])


class PlatformRunTotals(BaseModel):
    runs: int = Field(description="窗口内全部未删除的运行次数", examples=[1250])
    successes: int = Field(description="窗口内成功完成的运行次数", examples=[1000])
    eligible: int = Field(description="计入成功率分母的成功、失败和超时运行次数", examples=[1250])
    reported_tokens: int | None = Field(description="已报告的 Token 总量，无已报告用量时为空", examples=[125000, None])


class PlatformRunPage(BaseModel):
    window_started_at: datetime = Field(description="统计窗口开始时间", examples=["2026-12-03T15:20:30+08:00"])
    window_ended_at: datetime = Field(description="统计窗口结束时间", examples=["2026-12-04T15:20:30+08:00"])
    through: int = Field(description="固定窗口上界，Unix 毫秒时间戳", examples=[1796368830000])
    page: int = Field(description="当前页码，从 1 开始", examples=[1])
    size: int = Field(description="每页请求的记录数量", examples=[20])
    total: int = Field(description="符合当前状态筛选的运行次数", examples=[1250])
    totals: PlatformRunTotals = Field(
        description="按整个时间窗口汇总的运行和用量",
        examples=[
            {
                "runs": 1250,
                "successes": 1000,
                "eligible": 1250,
                "reported_tokens": 125000,
            },
        ],
    )
    items: list[PlatformRunOut] = Field(description="本页平台执行记录", examples=[[]])


class PlatformRunResponse(BaseModel):
    code: int = Field(description="业务状态码", examples=[200])
    message: str = Field(description="业务状态说明", examples=["操作成功"])
    data: PlatformRunPage = Field(
        description="平台执行分页结果及其窗口内的汇总指标",
        examples=[
            {
                "window_started_at": "2026-12-03T15:20:30+08:00",
                "window_ended_at": "2026-12-04T15:20:30+08:00",
                "through": 1796368830000,
                "page": 1,
                "size": 20,
                "total": 0,
                "totals": {
                    "runs": 0,
                    "successes": 0,
                    "eligible": 0,
                    "reported_tokens": None,
                },
                "items": [],
            },
        ],
    )
