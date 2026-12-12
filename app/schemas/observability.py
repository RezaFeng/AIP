# -*- coding: utf-8 -*-
"""可观测性追踪列表、轨迹回放、步骤分叉与聚合指标接口契约（v2）。"""

from typing import Any, Literal

from pydantic import BaseModel, Field

from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.observability import SpanStatus
from app.core.enums.run import RunState, RunTriggerSource
from app.core.http import UtcDatetime


class TraceSummaryOut(BaseModel):
    """单次智能体运行追踪概要。"""

    run_id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    trace_id: str | None = Field(default=None, description="W3C 分布式追踪 Trace ID", examples=["0af7651916cd43dd8448eb211c80319c"])
    session_id: str | None = Field(default=None, description="所属对话会话 ID", examples=["660e8400-e29b-41d4-a716-446655440000"])
    session_title: str | None = Field(default=None, description="所属对话会话标题", examples=["季度经营分析"])
    agent_id: int | None = Field(default=None, description="关联智能体 ID", examples=[1])
    agent_name: str | None = Field(default=None, description="关联智能体名称", examples=["财务分析助手"])
    display_name: str | None = Field(default=None, description="运行时展示名称（如子代理角色名）", examples=[None])
    parent_run_id: str | None = Field(default=None, description="父运行 ID，主运行为空", examples=[None])
    automation_id: str | None = Field(default=None, description="触发本次运行的自动化规则 ID", examples=[None])
    trigger_source: RunTriggerSource = Field(description="运行发起源（user/delegation/user_direct）", examples=["user"])
    state: RunState = Field(description="运行当前状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别编码", examples=[None])
    model_id: int | None = Field(default=None, description="使用的模型目录 ID", examples=[1])
    model_name: str | None = Field(default=None, description="使用的模型展示名称", examples=["Qwen3"])
    started_at: UtcDatetime | None = Field(default=None, description="运行开始时间（UTC）", examples=["2026-12-11T10:00:00Z"])
    finished_at: UtcDatetime | None = Field(default=None, description="运行结束时间（UTC）", examples=["2026-12-11T10:00:05Z"])
    duration_ms: int | None = Field(default=None, ge=0, description="运行总耗时（毫秒）", examples=[5120])
    ttft_ms: int | None = Field(default=None, ge=0, description="首字响应延迟（毫秒）", examples=[420])
    model_call_count: int = Field(default=0, ge=0, description="模型调用次数", examples=[2])
    tool_call_count: int = Field(default=0, ge=0, description="工具调用次数", examples=[3])
    subagent_count: int = Field(default=0, ge=0, description="委派子代理运行数", examples=[1])
    input_tokens: int | None = Field(default=None, ge=0, description="累计输入 Token 数", examples=[1200])
    output_tokens: int | None = Field(default=None, ge=0, description="累计输出 Token 数", examples=[450])
    cached_input_tokens: int | None = Field(default=None, ge=0, description="累计缓存命中输入 Token 数", examples=[600])
    reasoning_tokens: int | None = Field(default=None, ge=0, description="累计推理思考 Token 数", examples=[128])
    total_tokens: int | None = Field(default=None, ge=0, description="累计总 Token 数", examples=[1650])
    has_interrupts: bool = Field(default=False, description="本次运行是否触发过人工中断或审批", examples=[False])
    create_time: UtcDatetime = Field(description="运行创建时间（UTC）", examples=["2026-12-11T10:00:00Z"])


class TraceListPageOut(BaseModel):
    """分页运行追踪列表响应。"""

    items: list[TraceSummaryOut] = Field(description="当前页运行追踪列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的运行总数", examples=[42])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页记录数", examples=[20])


class SpanOut(BaseModel):
    """单个追踪 Span 节点详情。"""

    id: str = Field(description="Span 记录主键 ID", examples=["770e8400-e29b-41d4-a716-446655440000"])
    trace_id: str = Field(description="W3C 分布式追踪 Trace ID", examples=["0af7651916cd43dd8448eb211c80319c"])
    span_id: str = Field(description="W3C Span ID", examples=["b7ad6b7169203331"])
    parent_span_id: str | None = Field(default=None, description="父 Span ID", examples=[None])
    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    parent_run_id: str | None = Field(default=None, description="所属父运行 ID", examples=[None])
    span_kind: str = Field(description="Span 语义类别（run/model/tool/compaction/guard/interrupt/subagent）", examples=["model"])
    name: str = Field(description="Span 展示名称", examples=["model.step.1"])
    step_index: int | None = Field(default=None, description="图执行步骤序号", examples=[1])
    status: SpanStatus = Field(description="Span 执行状态（running/ok/error/cancelled/interrupted）", examples=["ok"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别编码", examples=[None])
    started_at_ms: int = Field(description="开始时间戳（毫秒）", examples=[1765447200000])
    ended_at_ms: int | None = Field(default=None, description="结束时间戳（毫秒）", examples=[1765447201200])
    duration_ms: int | None = Field(default=None, ge=0, description="持续耗时（毫秒）", examples=[1200])
    ttft_ms: int | None = Field(default=None, ge=0, description="模型首字响应延迟（毫秒）", examples=[320])
    model_id: int | None = Field(default=None, description="实际服务模型 ID", examples=[1])
    provider_id: int | None = Field(default=None, description="实际服务供应商 ID", examples=[1])
    model_name: str | None = Field(default=None, description="实际服务模型名称", examples=["Qwen3"])
    input_tokens: int | None = Field(default=None, ge=0, description="输入 Token 数", examples=[500])
    output_tokens: int | None = Field(default=None, ge=0, description="输出 Token 数", examples=[200])
    cached_input_tokens: int | None = Field(default=None, ge=0, description="缓存命中输入 Token 数", examples=[100])
    reasoning_tokens: int | None = Field(default=None, ge=0, description="推理思考 Token 数", examples=[64])
    total_tokens: int | None = Field(default=None, ge=0, description="总 Token 数", examples=[700])
    tool_call_id: str | None = Field(default=None, description="关联工具调用 ID", examples=[None])
    call_kind: str | None = Field(default=None, description="调用资源类型（tool/mcp/skill/plan）", examples=[None])
    checkpoint_id: str | None = Field(default=None, description="关联检查点 ID", examples=["cp-step-1"])
    forkable: bool = Field(default=False, description="该步骤是否允许分叉回放", examples=[True])
    attributes: dict[str, Any] | None = Field(default=None, description="脱敏扩展属性载荷", examples=[{"step": 1}])


class TrajectoryFrameOut(BaseModel):
    """轨迹回放时间轴中的单帧 AG-UI 事件。"""

    sequence: int = Field(ge=1, description="投影帧单调序号", examples=[1])
    ts_ms: int = Field(ge=0, description="事件发生时间戳（毫秒）", examples=[1765447200000])
    event: dict[str, Any] = Field(description="标准 AG-UI 协议事件载荷", examples=[{"type": "RUN_STARTED", "timestamp": 1765447200000}])


class TrajectoryArtifactOut(BaseModel):
    """轨迹中关联的运行生成产物摘要。"""

    artifact_id: str = Field(description="生成产物 ID", examples=["880e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="产物文件名", examples=["analysis.csv"])
    media_type: str | None = Field(default=None, description="媒体类型", examples=["text/csv"])
    byte_size: int | None = Field(default=None, ge=0, description="文件字节数", examples=[2048])
    run_id: str = Field(description="生成该产物的运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    visibility: ArtifactVisibility = Field(
        default=ArtifactVisibility.DELIVERABLE,
        description="产物可见性（deliverable 交付物或 internal 内部产物）",
        examples=["deliverable"],
    )
    tool_result: dict[str, Any] | None = Field(default=None, description="工具溢出结果元数据（非工具结果产物为空）", examples=[None])
    producer_name: str | None = Field(default=None, description="产物来源执行者名称（如委派子代理名称）", examples=[None])


class TrajectoryInterruptOut(BaseModel):
    """轨迹中记录的人工中断与审批处置摘要。"""

    id: str = Field(description="中断请求 ID", examples=["990e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    kind: str = Field(description="中断类型（tool_approval/user_question/delegation）", examples=["tool_approval"])
    state: str = Field(description="中断状态（pending/resolved/cancelled/expired）", examples=["resolved"])
    created_at: UtcDatetime = Field(description="中断创建时间（UTC）", examples=["2026-12-11T10:00:02Z"])
    resolved_at: UtcDatetime | None = Field(default=None, description="中断处置时间（UTC）", examples=["2026-12-11T10:00:04Z"])
    payload: dict[str, Any] = Field(description="脱敏后的中断上下文载荷", examples=[{"actions": []}])
    resolution: dict[str, Any] | None = Field(default=None, description="脱敏后的用户处置结果", examples=[{"decision": "approve"}])


class SubagentTrajectoryOut(BaseModel):
    """子代理委派运行的回放轨迹片段。"""

    run: TraceSummaryOut = Field(description="子代理运行概要", examples=[{}])
    frames: list[TrajectoryFrameOut] = Field(default_factory=list, description="子代理 AG-UI 事件帧序列", examples=[[]])
    artifacts: list[TrajectoryArtifactOut] = Field(default_factory=list, description="子代理生成的产物列表", examples=[[]])


class RunTrajectoryOut(BaseModel):
    """单次运行的完整端到端轨迹回放响应。"""

    run: TraceSummaryOut = Field(description="主运行追踪概要", examples=[{}])
    input_text: str | None = Field(default=None, description="用户输入正文", examples=["请汇总本季度销售数据"])
    system_prompt_preview: str | None = Field(default=None, description="脱敏截断后的系统指令快照预览", examples=["你是一名数据分析助手"])
    agent_config_version: int | None = Field(default=None, description="提交时智能体配置版本", examples=[1])
    prompt_version: int | None = Field(default=None, description="提交时系统指令版本", examples=[1])
    context_window: int | None = Field(default=None, description="模型上下文窗口大小", examples=[128000])
    max_output_tokens: int | None = Field(default=None, description="提交时最大输出 Token 上限", examples=[4096])
    workspace_mode: str = Field(description="运行工作区模式（shared/readonly/isolated）", examples=["shared"])
    timeline_start_ms: int = Field(ge=0, description="时间轴起点时间戳（毫秒）", examples=[1765447200000])
    timeline_end_ms: int = Field(ge=0, description="时间轴终点时间戳（毫秒）", examples=[1765447205120])
    spans: list[SpanOut] = Field(default_factory=list, description="主运行及子代理的完整 Span 列表", examples=[[]])
    frames: list[TrajectoryFrameOut] = Field(default_factory=list, description="主运行 AG-UI 协议回放帧序列", examples=[[]])
    subagents: list[SubagentTrajectoryOut] = Field(default_factory=list, description="关联委派子代理轨迹列表", examples=[[]])
    interrupts: list[TrajectoryInterruptOut] = Field(default_factory=list, description="关联人工中断与审批列表", examples=[[]])
    artifacts: list[TrajectoryArtifactOut] = Field(default_factory=list, description="主运行生成的产物列表", examples=[[]])
    can_fork_run: bool = Field(default=False, description="是否允许从该运行或其可分叉步骤创建新会话", examples=[True])


class TrajectoryEvalSampleOut(BaseModel):
    """从运行轨迹提取的 Agent Studio 提示词评测样本。"""

    agent_id: int | None = Field(default=None, description="关联智能体 ID", examples=[1])
    source_run_id: str = Field(description="来源运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    question: str = Field(description="提取的用户输入问题", examples=["请汇总本季度销售数据"])
    reference_answer: str | None = Field(default=None, description="提取的助手最终参考回答", examples=["本季度总销售额为 1200 万元。"])
    expected_contains: str | None = Field(default=None, description="建议的预期包含关键词片段", examples=["1200 万元"])


class DailyMetricPointOut(BaseModel):
    """按日聚合的运行量、失败数、Token 与耗时趋势点。"""

    date: str = Field(description="统计日期（YYYY-MM-DD）", examples=["2026-12-11"])
    total_runs: int = Field(default=0, ge=0, description="当日总运行次数", examples=[25])
    failed_runs: int = Field(default=0, ge=0, description="当日失败运行次数", examples=[2])
    total_tokens: int = Field(default=0, ge=0, description="当日消耗总 Token 数", examples=[48200])
    avg_duration_ms: float | None = Field(default=None, ge=0, description="当日平均运行耗时（毫秒）", examples=[3250.5])


class ModelMetricRowOut(BaseModel):
    """按模型聚合的调用量、Token、缓存命中与延迟统计行。"""

    model_id: int | None = Field(default=None, description="模型目录 ID", examples=[1])
    model_name: str = Field(description="模型展示名称", examples=["Qwen3"])
    call_count: int = Field(default=0, ge=0, description="模型调用总次数", examples=[64])
    input_tokens: int = Field(default=0, ge=0, description="模型累计输入 Token 数", examples=[68000])
    total_tokens: int = Field(default=0, ge=0, description="模型累计总 Token 数", examples=[92000])
    cached_input_tokens: int = Field(default=0, ge=0, description="模型累计缓存命中输入 Token 数", examples=[31000])
    avg_ttft_ms: float | None = Field(default=None, ge=0, description="平均首字延迟（毫秒）", examples=[380.2])
    avg_duration_ms: float | None = Field(default=None, ge=0, description="平均调用耗时（毫秒）", examples=[1850.0])
    error_count: int = Field(default=0, ge=0, description="模型调用失败次数", examples=[1])


class ToolMetricRowOut(BaseModel):
    """按工具聚合的调用次数、失败率与平均耗时统计行。"""

    tool_name: str = Field(description="工具名称", examples=["code_execution"])
    call_kind: str | None = Field(default=None, description="工具调用类别（tool/mcp/skill/plan）", examples=["tool"])
    total_calls: int = Field(default=0, ge=0, description="工具调用总次数", examples=[40])
    failed_calls: int = Field(default=0, ge=0, description="工具调用失败次数", examples=[3])
    error_rate: float = Field(default=0.0, ge=0.0, le=1.0, description="工具失败率（0 到 1）", examples=[0.075])
    avg_duration_ms: float | None = Field(default=None, ge=0, description="工具平均执行耗时（毫秒）", examples=[620.4])


class FailureCountOut(BaseModel):
    """按脱敏故障码聚合的失败计数条目。"""

    failure_code: str = Field(description="脱敏故障类别编码", examples=["model_timeout"])
    count: int = Field(ge=0, description="出现次数", examples=[4])


class ObservabilityOverviewOut(BaseModel):
    """个人或全局匿名化可观测性聚合概览响应。"""

    scope: Literal["personal", "global"] = Field(description="统计视图范围（personal 个人或 global 管理员全局匿名）", examples=["personal"])
    window_days: int = Field(ge=1, description="统计时间窗口天数", examples=[7])
    total_runs: int = Field(default=0, ge=0, description="窗口内总运行次数", examples=[120])
    completed_runs: int = Field(default=0, ge=0, description="窗口内成功完成次数", examples=[110])
    failed_runs: int = Field(default=0, ge=0, description="窗口内失败次数", examples=[6])
    cancelled_runs: int = Field(default=0, ge=0, description="窗口内取消次数", examples=[2])
    timed_out_runs: int = Field(default=0, ge=0, description="窗口内超时次数", examples=[2])
    success_rate: float = Field(default=0.0, ge=0.0, le=1.0, description="运行成功率（0 到 1）", examples=[0.916667])
    avg_duration_ms: float | None = Field(default=None, ge=0, description="平均运行耗时（毫秒）", examples=[3420.5])
    p50_duration_ms: float | None = Field(default=None, ge=0, description="运行耗时 P50 分位（毫秒）", examples=[2800.0])
    p95_duration_ms: float | None = Field(default=None, ge=0, description="运行耗时 P95 分位（毫秒）", examples=[8900.0])
    avg_ttft_ms: float | None = Field(default=None, ge=0, description="模型平均首字延迟（毫秒）", examples=[410.0])
    p95_ttft_ms: float | None = Field(default=None, ge=0, description="模型首字延迟 P95 分位（毫秒）", examples=[950.0])
    total_input_tokens: int = Field(default=0, ge=0, description="窗口内总输入 Token 数", examples=[150000])
    total_output_tokens: int = Field(default=0, ge=0, description="窗口内总输出 Token 数", examples=[45000])
    total_cached_input_tokens: int = Field(default=0, ge=0, description="窗口内总缓存命中输入 Token 数", examples=[52000])
    total_reasoning_tokens: int = Field(default=0, ge=0, description="窗口内总推理思考 Token 数", examples=[8000])
    total_tokens: int = Field(default=0, ge=0, description="窗口内总 Token 消耗", examples=[195000])
    cache_hit_rate: float = Field(default=0.0, ge=0.0, le=1.0, description="输入缓存命中率（0 到 1）", examples=[0.346667])
    total_tool_calls: int = Field(default=0, ge=0, description="窗口内工具调用总次数", examples=[88])
    failed_tool_calls: int = Field(default=0, ge=0, description="窗口内工具调用失败次数", examples=[4])
    tool_error_rate: float = Field(default=0.0, ge=0.0, le=1.0, description="工具调用失败率（0 到 1）", examples=[0.045455])
    compaction_count: int = Field(default=0, ge=0, description="窗口内上下文压缩触发次数", examples=[5])
    doom_loop_count: int = Field(default=0, ge=0, description="窗口内死循环防呆护栏触发次数", examples=[1])
    interrupt_count: int = Field(default=0, ge=0, description="窗口内人工中断与审批次数", examples=[7])
    daily_series: list[DailyMetricPointOut] = Field(default_factory=list, description="按日聚合趋势序列", examples=[[]])
    by_model: list[ModelMetricRowOut] = Field(default_factory=list, description="按模型维度聚合统计列表", examples=[[]])
    top_failing_tools: list[ToolMetricRowOut] = Field(default_factory=list, description="高频失败工具排行列表", examples=[[]])
    failure_breakdown: list[FailureCountOut] = Field(default_factory=list, description="按脱敏故障码分布列表", examples=[[]])
    otlp_enabled: bool = Field(default=False, description="当前实例是否启用了 OTLP/HTTP 外部追踪导出", examples=[False])
