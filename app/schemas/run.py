# -*- coding: utf-8 -*-
"""运行生命周期、中断处置与 AG-UI 能力契约（v2）。"""

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunExecutionPhase, RunState, RunTriggerSource
from app.core.enums.tool import SessionApprovalScope
from app.core.http import SHANGHAI_TZ, UtcDatetime
from app.schemas.task_list import TaskListSnapshotOut


def compute_run_elapsed_ms(
    *,
    create_time: datetime | None,
    started_at: datetime | None,
    finished_at: datetime | None,
) -> int | None:
    """统一计算运行进入终态后的总耗时（毫秒）；未结束返回 None，历史数据无 started_at 时回退 create_time。"""
    if finished_at is None:
        return None
    origin = started_at or create_time
    if origin is None:
        return None
    start_dt = origin.replace(tzinfo=SHANGHAI_TZ) if origin.tzinfo is None else origin
    end_dt = finished_at.replace(tzinfo=SHANGHAI_TZ) if finished_at.tzinfo is None else finished_at
    return max(0, int(round((end_dt - start_dt).total_seconds() * 1000)))


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="使用的模型 ID", examples=[1])
    agent_id: int | None = Field(description="关联的智能体 ID", examples=[1])
    session_id: str | None = Field(description="关联的会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    space_id: str | None = Field(default=None, description="所属协作空间 ID；个人会话运行为空", examples=[None])
    triggered_by_user_id: int | None = Field(default=None, description="协作空间内发起本次运行的用户 ID", examples=[None])
    credential_actor_id: int | None = Field(default=None, description="工具与连接器凭据执行主体用户 ID", examples=[None])
    trigger_message_seq: int | None = Field(default=None, description="触发本次运行的空间消息序号", examples=[None])
    handoff_from_run_id: str | None = Field(
        default=None,
        description="触发本轮受控转交的来源运行 ID；非转交运行为空",
        examples=[None, "550e8400-e29b-41d4-a716-446655440000"],
    )
    handoff_from_agent_name: str | None = Field(
        default=None,
        description="触发本轮受控转交的来源运行展示名称；非转交运行为空",
        examples=[None, "财务分析专员"],
    )
    handoff_reason: str | None = Field(
        default=None,
        description="专职智能体发起受控转交的原因说明",
        examples=[None, "需要法务专员复核合同违约条款"],
    )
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
    model_call_count: int = Field(description="本次运行已开始的模型调用次数", examples=[1])
    reported_total_tokens: int = Field(description="本次运行上游已报告的总 Token 数", examples=[1250])
    reported_input_tokens: int = Field(default=0, ge=0, description="本次运行上游已报告的输入 Token 数", examples=[900])
    reported_cached_input_tokens: int = Field(default=0, ge=0, description="本次运行上游已报告的缓存命中输入 Token 数", examples=[300])
    reported_output_tokens: int = Field(default=0, ge=0, description="本次运行上游已报告的输出 Token 数", examples=[350])
    reported_reasoning_tokens: int = Field(default=0, ge=0, description="本次运行上游已报告的推理思考 Token 数", examples=[120])
    require_mcp_approval: bool = Field(default=False, description="本轮使用者是否要求全部 MCP 调用审批", examples=[False])
    tool_call_count: int = Field(description="本次运行已开始的工具调用次数", examples=[2])
    thread_id: str = Field(description="检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    state: RunState = Field(description="运行状态", examples=["queued"])
    execution_phase: str = Field(
        default=RunExecutionPhase.QUEUED.value,
        description="细粒度执行阶段投影（queued/preparing/thinking/tool_executing/compacting/waiting_human/waiting_subagents/sleeping/finishing/terminal）",
        examples=["queued", "thinking", "tool_executing", "waiting_human"],
    )
    active_interrupt_kind: str | None = Field(
        default=None,
        description="当前活跃中断类型投影；非中断态为空",
        examples=[None, "tool_approval", "delegation"],
    )
    version: int = Field(default=0, ge=0, description="运行乐观锁版本号", examples=[1])
    event_seq: int = Field(description="最新事件序号", examples=[1])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="运行期动态任务清单最新快照", examples=[None])
    failure_code: str | None = Field(description="脱敏故障类别", examples=["model_error"])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-22T14:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-10-22T14:00:00Z"])
    started_at: UtcDatetime | None = Field(
        default=None,
        description="运行首次进入执行态的时间（UTC）；尚未开始执行或历史数据为空",
        examples=["2026-12-16T12:00:01Z", None],
    )
    finished_at: UtcDatetime | None = Field(
        default=None,
        description="运行进入终态的时间（UTC）；运行中为空",
        examples=["2026-12-16T12:01:25Z", None],
    )
    elapsed_ms: int | None = Field(
        default=None,
        ge=0,
        description="运行进入终态后的总耗时（毫秒）；进行中为空",
        examples=[84000, None],
    )

    @classmethod
    def from_run(
        cls,
        run: object,
        event_seq: int,
        *,
        interrupt_kind: InterruptKind | str | None = None,
        pending_interrupt_id: str | None = None,
        handoff_from_agent_name: str | None = None,
    ) -> "RunOut":
        derived = {
            "event_seq",
            "run_kind",
            "interrupt_kind",
            "pending_interrupt_id",
            "handoff_from_agent_name",
            "created_at",
            "updated_at",
            "started_at",
            "finished_at",
            "elapsed_ms",
            "reported_input_tokens",
            "reported_cached_input_tokens",
            "reported_output_tokens",
            "reported_reasoning_tokens",
        }
        payload = {field: getattr(run, field) for field in cls.model_fields if field not in derived}
        for token_field in (
            "reported_input_tokens",
            "reported_cached_input_tokens",
            "reported_output_tokens",
            "reported_reasoning_tokens",
        ):
            payload[token_field] = max(0, int(getattr(run, token_field, 0) or 0))
        if not payload.get("execution_phase"):
            payload["execution_phase"] = RunExecutionPhase.QUEUED.value
        create_time = getattr(run, "create_time")
        started_at = getattr(run, "started_at", None)
        finished_at = getattr(run, "finished_at", None)
        payload["event_seq"] = event_seq
        payload["run_kind"] = "subagent" if getattr(run, "parent_run_id", None) else "main"
        payload["interrupt_kind"] = interrupt_kind
        payload["pending_interrupt_id"] = pending_interrupt_id
        payload["handoff_from_agent_name"] = handoff_from_agent_name
        payload["create_time"] = create_time
        payload["update_time"] = getattr(run, "update_time")
        payload["started_at"] = started_at
        payload["finished_at"] = finished_at
        payload["elapsed_ms"] = compute_run_elapsed_ms(
            create_time=create_time,
            started_at=started_at,
            finished_at=finished_at,
        )
        return cls.model_validate(payload)


class RunPageOut(BaseModel):
    items: list[RunOut] = Field(description="当前页运行列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的运行总数", examples=[10])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class RunQueuedUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input_text: str = Field(
        min_length=1,
        max_length=MAX_RUN_INPUT_CHARS,
        description="修改后的排队运行用户输入正文",
        examples=["请改为汇总华南区 2026 年 Q4 营收明细"],
    )


class RunSteerIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(
        min_length=1,
        max_length=MAX_RUN_INPUT_CHARS,
        description="运行中途追加的用户引导或纠偏指令正文",
        examples=["请重点核对 2026 年 Q4 华东区数据"],
    )
    priority: Literal["asap", "when_idle"] = Field(
        default="asap",
        description="引导消息投递优先级：asap 在下一节点尽早注入（默认），when_idle 待本轮收尾空闲时投递",
        examples=["asap", "when_idle"],
    )


class RunSteerUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str | None = Field(
        default=None,
        min_length=1,
        max_length=MAX_RUN_INPUT_CHARS,
        description="更新后的引导指令正文；省略时保持原正文",
        examples=["请重点核对 2026 年 Q4 华南区数据"],
    )
    priority: Literal["asap", "when_idle"] | None = Field(
        default=None,
        description="更新后的投递优先级（asap 或 when_idle）；省略时保持原优先级",
        examples=["asap", "when_idle"],
    )


class RunSteerOut(BaseModel):
    id: str = Field(description="引导消息唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="目标运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    content: str = Field(description="引导指令正文", examples=["请重点核对 2026 年 Q4 华东区数据"])
    priority: Literal["asap", "when_idle"] = Field(
        default="asap",
        description="引导消息当前投递优先级（asap 尽早注入或 when_idle 空闲投递）",
        examples=["asap", "when_idle"],
    )
    sender_user_id: int | None = Field(default=None, description="提交该引导消息的用户 ID", examples=[1])
    sender_name: str | None = Field(default=None, description="提交该引导消息的用户展示名", examples=["张工"])
    created_at: str = Field(description="引导消息入队时间戳", examples=["2026-12-10T22:00:00+08:00"])
    pending_count: int = Field(default=0, ge=0, description="当前待注入引导队列长度", examples=[1])
    state: RunState = Field(description="运行当前状态", examples=["running"])


class RunSteerWithdrawOut(BaseModel):
    id: str = Field(description="已撤回引导消息唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str = Field(description="目标运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    withdrawn: bool = Field(default=True, description="是否已成功从待注入队列撤回", examples=[True])
    pending_count: int = Field(default=0, ge=0, description="撤回后待注入引导队列长度", examples=[0])
    state: RunState = Field(description="运行当前状态", examples=["running"])


class RunSendNowOut(BaseModel):
    queued_run_id: str = Field(description="已撤回的排队主运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    target_run_id: str = Field(description="接收立即引导注入的当前活跃主运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    cancelled_queued_run: bool = Field(default=True, description="是否已同事务撤回原排队主运行", examples=[True])
    steering: RunSteerOut = Field(description="以 asap 优先级写入活跃主运行的引导消息详情", examples=[{
        "id": "550e8400-e29b-41d4-a716-446655440002",
        "run_id": "550e8400-e29b-41d4-a716-446655440000",
        "content": "请优先补充风险提示",
        "priority": "asap",
        "sender_user_id": 1,
        "sender_name": "张工",
        "created_at": "2026-12-10T22:00:00+08:00",
        "pending_count": 1,
        "state": "running",
    }])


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


class StagnationAlertResolveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["stagnation_alert"] = Field(default="stagnation_alert", description="语义停滞告警中断类型标识", examples=["stagnation_alert"])
    decision: Literal["approve", "resolve", "answer", "stop", "reject"] = Field(description="停滞告警处置决定（继续或停止）", examples=["approve"])
    answer: dict[str, Any] | None = Field(
        default=None,
        description="可选的继续执行纠偏指导或补充说明",
        examples=[{"guidance": "跳过当前报错接口，改用本地历史数据继续分析"}],
    )


class ToolReconciliationItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action_id: str = Field(min_length=1, max_length=64, description="待核对工具操作记录稳定 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    outcome: Literal["confirm_succeeded", "confirm_not_executed", "close_unresolved"] = Field(
        description="人工核对结论：确认成功、确认未执行或结束为未解决",
        examples=["confirm_succeeded"],
    )
    evidence: dict[str, Any] = Field(
        default_factory=dict,
        description="核对凭据或人工调查说明（确认成功时不能为空）",
        examples=[{"remote_receipt_id": "TX-20261219-001"}],
    )
    result_summary: str | None = Field(
        default=None,
        max_length=4000,
        description="可选的核对结果摘要，恢复后反馈给模型",
        examples=["已通过远端账单确认扣款成功，单号 TX-20261219-001"],
    )
    retry_requested: bool = Field(
        default=False,
        description="仅在 confirm_not_executed 下允许请求以新动作身份重试",
        examples=[False],
    )
    acknowledge_risk: bool = Field(
        default=False,
        description="请求人工重做时必须显式确认重复副作用风险",
        examples=[False],
    )


class ToolReconciliationResolveIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["tool_reconciliation"] = Field(
        default="tool_reconciliation",
        description="不确定工具副作用人工核对中断类型标识",
        examples=["tool_reconciliation"],
    )
    decision: Literal["resolve", "stop"] = Field(
        description="核对处置决定（提交结构化核对结论或停止任务；禁止用普通批准隐式确认已执行）",
        examples=["resolve"],
    )
    reconciliations: list[ToolReconciliationItemIn] | None = Field(
        default=None,
        description="逐项工具操作核对结论列表",
        examples=[None],
    )
    answer: dict[str, Any] | None = Field(
        default=None,
        description="兼容结构化核对载体（可包含 reconciliations 列表）",
        examples=[None],
    )


RunInterruptResolveIn = Annotated[
    ToolApprovalResolveIn | ToolReconciliationResolveIn | UserQuestionResolveIn | StagnationAlertResolveIn,
    Field(discriminator="kind"),
]


class RunExternalEventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="外部系统回调携带的结构化事件载荷",
        examples=[{"status": "approved", "ticket_id": "TICK-001"}],
    )
    idempotency_key: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="可选的外部事件投递幂等键",
        examples=["evt-20261215-001"],
    )


class RunExternalEventOut(BaseModel):
    correlation_key: str = Field(description="外部事件关联匹配键", examples=["approval:ticket-001"])
    resolved_count: int = Field(ge=0, description="本次成功唤醒的运行中断数量", examples=[1])
    run_ids: list[str] = Field(
        default_factory=list,
        description="被本次外部事件唤醒的运行 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )
    interrupt_ids: list[str] = Field(
        default_factory=list,
        description="本次转为已解决状态的中断 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440001"]],
    )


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
    can_current_user_approve: bool = Field(
        default=True,
        description="当前请求用户是否具有审批或处置该中断的权限",
        examples=[True],
    )
    expires_at: UtcDatetime | None = Field(default=None, description="中断到期时间（UTC），空值表示无超时倒计时", examples=[None])
    resolved_at: UtcDatetime | None = Field(default=None, description="中断处置时间（UTC）", examples=["2026-10-22T14:30:00Z"])
    created_at: UtcDatetime | None = Field(default=None, validation_alias="create_time", description="中断创建时间（UTC）", examples=["2026-10-22T14:00:00Z"])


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
