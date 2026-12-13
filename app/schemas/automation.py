# -*- coding: utf-8 -*-
"""Agent 自动化（Automations）请求与响应契约 Schema。"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchSource,
    AutomationDispatchState,
    AutomationPauseReason,
    AutomationSessionMode,
    AutomationState,
    AutomationTriggerType,
    WebhookAuthMode,
)
from app.core.http import UtcDatetime


class AutomationStandingGrantToolOut(BaseModel):
    """自动化已授予常驻免审批权限的单个工具条目。"""

    tool_id: int | None = Field(default=None, description="工具或远端连接工具标识 ID", examples=[12, None])
    connection_id: int | None = Field(default=None, description="MCP 连接 ID（仅 MCP 工具有值）", examples=[3, None])
    remote_name: str | None = Field(default=None, description="MCP 远端工具名称", examples=["send_message", None])
    name: str = Field(description="工具可读展示名称", examples=["飞书消息推送"])


class AutomationStandingGrantsOut(BaseModel):
    """自动化常驻工具免审批授权（Standing Grants）摘要。"""

    mode: str = Field(description="当前放行策略模式：ask / allow_tools / allow_all", examples=["allow_tools"])
    version: int = Field(description="常驻授权并发乐观锁版本号", examples=[2])
    tools: list[AutomationStandingGrantToolOut] = Field(
        default_factory=list,
        description="已授予免审批放行的工具列表",
        examples=[[{"tool_id": 12, "connection_id": 3, "remote_name": "send_message", "name": "飞书消息推送"}]],
    )


class AutomationWebhookConfigOut(BaseModel):
    """Inbound Webhook 公开接入配置（绝不包含明文密钥）。"""

    webhook_key: str = Field(description="不透明回调路径标识", examples=["wh_9f3c2a1b4d8e"])
    callback_path: str = Field(description="相对站点的 Webhook 回调路径", examples=["/api/v2/automations/webhooks/wh_9f3c2a1b4d8e"])
    auth_mode: WebhookAuthMode = Field(description="鉴权模式：bearer_token 或 hmac_sha256", examples=[WebhookAuthMode.BEARER_TOKEN])
    header_name: str = Field(description="Token 鉴权模式读取的请求头名称", examples=["Authorization"])
    secret_hint: str | None = Field(default=None, description="密钥脱敏尾缀提示；为空表示尚未签发密钥", examples=["ypwh_...9a2f", None])
    has_secret: bool = Field(description="是否已配置有效 Webhook 密钥", examples=[True])


class AutomationCreateIn(BaseModel):
    """创建自动化规则请求体。"""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=128, description="自动化名称", examples=["每日竞品简报"])
    description: str | None = Field(default=None, max_length=512, description="自动化补充说明", examples=["每天上午汇总行业动态并生成报告"])
    prompt: str = Field(
        min_length=1,
        max_length=16384,
        description="触发时下发给目标智能体的执行指令",
        examples=["汇总过去 24 小时的重要更新并输出 Markdown 摘要"],
    )
    agent_id: int | None = Field(default=None, ge=1, description="目标智能体 ID；留空表示使用平台默认主控智能体", examples=[None, 5])
    model_id: int | None = Field(default=None, ge=1, description="可选模型覆写 ID；留空继承目标智能体默认模型", examples=[None, 2])
    trigger_type: AutomationTriggerType = Field(description="触发器类型：once / cron / interval / webhook", examples=[AutomationTriggerType.CRON])
    trigger_config: dict[str, Any] = Field(default_factory=dict, description="触发器配置对象", examples=[{"expression": "0 9 * * 1-5"}])
    timezone: str = Field(default="Asia/Shanghai", min_length=1, max_length=64, description="IANA 时区名称", examples=["Asia/Shanghai"])
    session_mode: AutomationSessionMode = Field(
        default=AutomationSessionMode.FRESH,
        description="执行会话模式：fresh 或 reuse",
        examples=[AutomationSessionMode.FRESH],
    )
    approval_policy: AutomationApprovalPolicy = Field(
        default=AutomationApprovalPolicy.WAIT_APPROVAL,
        description="无人值守写操作审批策略：wait_approval / deny_unapproved / auto_approve",
        examples=[AutomationApprovalPolicy.WAIT_APPROVAL],
    )
    source_session_id: str | None = Field(
        default=None,
        max_length=36,
        description="在对话中创建时关联的来源会话 ID",
        examples=[None, "550e8400-e29b-41d4-a716-446655440000"],
    )
    project_id: str | None = Field(
        default=None,
        max_length=36,
        description="所属个人项目工作区 ID；留空表示默认工作区",
        examples=[None, "550e8400-e29b-41d4-a716-446655440000"],
    )


class AutomationUpdateIn(BaseModel):
    """局部更新自动化规则请求体。"""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=128, description="自动化名称", examples=["工作日早报"])
    description: str | None = Field(default=None, max_length=512, description="自动化补充说明", examples=["工作日 9 点汇总"])
    prompt: str | None = Field(default=None, min_length=1, max_length=16384, description="执行指令", examples=["整理昨日核心数据并生成摘要"])
    agent_id: int | None = Field(default=None, ge=1, description="目标智能体 ID；显式传 null 切回平台默认主控", examples=[None, 5])
    model_id: int | None = Field(default=None, ge=1, description="可选模型覆写 ID；显式传 null 恢复继承", examples=[None, 2])
    trigger_type: AutomationTriggerType | None = Field(default=None, description="触发器类型", examples=[AutomationTriggerType.CRON])
    trigger_config: dict[str, Any] | None = Field(default=None, description="触发器配置对象", examples=[{"expression": "0 9 * * *"}])
    timezone: str | None = Field(default=None, min_length=1, max_length=64, description="IANA 时区名称", examples=["Asia/Shanghai"])
    session_mode: AutomationSessionMode | None = Field(default=None, description="执行会话模式", examples=[AutomationSessionMode.FRESH])
    approval_policy: AutomationApprovalPolicy | None = Field(default=None, description="无人值守审批策略", examples=[AutomationApprovalPolicy.WAIT_APPROVAL])
    project_id: str | None = Field(
        default=None,
        max_length=36,
        description="移动所属项目工作区 ID；显式传 null 移回默认工作区",
        examples=[None, "550e8400-e29b-41d4-a716-446655440000"],
    )


class AutomationOut(BaseModel):
    """自动化规则详情与列表条目响应。"""

    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(description="自动化规则 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    owner_id: int = Field(description="所属用户 ID", examples=[1])
    owner_name: str | None = Field(default=None, description="任务创建人展示名称", examples=["张三"])
    scope: Literal["personal", "space"] = Field(
        default="personal",
        description="自动化归属域：personal 个人任务，space 协作群任务",
        examples=["personal", "space"],
    )
    space_id: str | None = Field(default=None, description="关联协作空间 ID；空值表示个人自动化规则", examples=[None, "550e8400-e29b-41d4-a716-446655440000"])
    space_title: str | None = Field(default=None, description="所属协作空间名称（仅协作群任务有值）", examples=["迎峰度冬保电协同群", None])
    project_id: str | None = Field(
        default=None,
        description="所属个人项目工作区 ID；空值表示默认工作区",
        examples=[None, "550e8400-e29b-41d4-a716-446655440000"],
    )
    project_name: str | None = Field(default=None, description="所属个人项目工作区名称；空值表示默认工作区", examples=["产品研发工作区", None])
    can_manage: bool = Field(
        default=True,
        description="当前用户是否有权编辑、启停、试跑、停止运行或删除该任务",
        examples=[True, False],
    )
    active_run_id: str | None = Field(
        default=None,
        description="当前正在运行或待审批的关联根运行 ID（无在途运行时为空）",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )
    name: str = Field(description="自动化名称", examples=["每日竞品简报"])
    description: str | None = Field(default=None, description="自动化补充说明", examples=["每天上午汇总行业动态"])
    prompt: str = Field(description="执行指令原文", examples=["汇总过去 24 小时重要更新"])
    agent_id: int | None = Field(default=None, description="绑定目标智能体 ID；空值表示平台默认主控", examples=[None, 5])
    agent_name: str | None = Field(default=None, description="目标智能体可读名称", examples=["Leader Agent"])
    model_id: int | None = Field(default=None, description="可选模型覆写 ID", examples=[None, 2])
    trigger_type: AutomationTriggerType = Field(description="触发器类型", examples=[AutomationTriggerType.CRON])
    trigger_config: dict[str, Any] = Field(description="规范化触发器配置", examples=[{"expression": "0 9 * * 1-5"}])
    schedule_summary: str = Field(description="面向用户的自然中文调度描述", examples=["每个工作日 09:00"])
    timezone: str = Field(description="IANA 时区名称", examples=["Asia/Shanghai"])
    session_mode: AutomationSessionMode = Field(description="执行会话模式", examples=[AutomationSessionMode.FRESH])
    dedicated_session_id: str | None = Field(default=None, description="reuse 模式专属会话 ID", examples=[None])
    source_session_id: str | None = Field(default=None, description="对话内创建时的来源会话 ID", examples=[None])
    approval_policy: AutomationApprovalPolicy = Field(description="无人值守审批策略", examples=[AutomationApprovalPolicy.WAIT_APPROVAL])
    standing_grants: AutomationStandingGrantsOut = Field(
        description="常驻工具免审批授权摘要",
        examples=[{"mode": "ask", "version": 1, "tools": []}],
    )
    state: AutomationState = Field(description="自动化生命周期状态：active / paused / completed", examples=[AutomationState.ACTIVE])
    pause_reason: AutomationPauseReason | None = Field(default=None, description="暂停原因", examples=[None])
    consecutive_failures: int = Field(description="当前连续失败次数", examples=[0])
    next_run_at: UtcDatetime | None = Field(default=None, description="下次计划触发时间（UTC）", examples=["2026-12-12T01:00:00Z"])
    last_triggered_at: UtcDatetime | None = Field(default=None, description="最近一次触发时间（UTC）", examples=["2026-12-11T01:00:00Z"])
    last_dispatch_status: AutomationDispatchState | None = Field(default=None, description="最近一次触发状态", examples=[AutomationDispatchState.COMPLETED])
    webhook: AutomationWebhookConfigOut | None = Field(default=None, description="Webhook 触发器公开接入配置", examples=[None])
    unread_count: int = Field(default=0, description="该自动化下的未读触发记录数", examples=[0])
    waiting_approval_count: int = Field(default=0, description="该自动化下的待审批记录数", examples=[0])
    version: int = Field(description="乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-12-11T12:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-12-11T12:00:00Z"])


class AutomationCreateOut(AutomationOut):
    """创建自动化响应（仅创建 Webhook 类型时一次性返回明文密钥）。"""

    webhook_secret: str | None = Field(
        default=None,
        description="仅创建 Webhook 自动化时一次性返回的明文密钥，后续不再明文展示",
        examples=[None, "ypwh_example_secret_once"],
    )


class AutomationPageOut(BaseModel):
    """自动化分页列表响应。"""

    items: list[AutomationOut] = Field(description="当前页自动化列表", examples=[[]])
    total: int = Field(description="匹配总数", examples=[0])
    page: int = Field(description="当前页码", examples=[1])
    page_size: int = Field(description="每页数量", examples=[20])


class AutomationSchedulePreviewIn(BaseModel):
    """触发规则预览请求体。"""

    trigger_type: AutomationTriggerType = Field(description="触发器类型", examples=[AutomationTriggerType.CRON])
    trigger_config: dict[str, Any] = Field(default_factory=dict, description="待校验与预览的触发器配置", examples=[{"expression": "0 9 * * 1-5"}])
    timezone: str = Field(default="Asia/Shanghai", min_length=1, max_length=64, description="IANA 时区名称", examples=["Asia/Shanghai"])
    count: int = Field(default=3, ge=1, le=10, description="预计预览的未来触发次数", examples=[3])


class AutomationSchedulePreviewOut(BaseModel):
    """触发规则预览响应。"""

    valid: bool = Field(description="配置是否合法", examples=[True])
    schedule_summary: str = Field(description="中文可读调度描述", examples=["每个工作日 09:00"])
    next_runs: list[str] = Field(description="未来若干次预计触发时间（目标时区 ISO 格式）", examples=[["2026-12-14 09:00:00", "2026-12-15 09:00:00"]])
    error: str | None = Field(default=None, description="不合法时的错误提示", examples=[None])


class AutomationDispatchOut(BaseModel):
    """单次触发与派发审计记录响应。"""

    id: str = Field(description="触发记录 ID", examples=["660e8400-e29b-41d4-a716-446655440000"])
    automation_id: str = Field(description="所属自动化 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    automation_name: str = Field(description="所属自动化名称", examples=["每日竞品简报"])
    project_id: str | None = Field(
        default=None,
        description="所属个人项目工作区 ID；空值表示默认工作区",
        examples=[None, "550e8400-e29b-41d4-a716-446655440000"],
    )
    project_name: str | None = Field(default=None, description="所属个人项目工作区名称；空值表示默认工作区", examples=["产品研发工作区", None])
    trigger_source: AutomationDispatchSource = Field(description="触发来源：schedule / manual / webhook", examples=[AutomationDispatchSource.SCHEDULE])
    scheduled_at: UtcDatetime | None = Field(default=None, description="计划触发时间（UTC）", examples=["2026-12-11T01:00:00Z"])
    triggered_at: UtcDatetime = Field(description="实际触发时间（UTC）", examples=["2026-12-11T01:00:01Z"])
    finished_at: UtcDatetime | None = Field(default=None, description="关联运行结束时间（UTC）", examples=["2026-12-11T01:00:45Z"])
    dispatch_state: AutomationDispatchState = Field(description="派发状态", examples=[AutomationDispatchState.COMPLETED])
    reason_code: str | None = Field(default=None, description="跳过、未命中或失败原因码", examples=[None])
    error_message: str | None = Field(default=None, description="脱敏错误或跳过说明", examples=[None])
    session_id: str | None = Field(default=None, description="关联执行会话 ID", examples=["770e8400-e29b-41d4-a716-446655440000"])
    run_id: str | None = Field(default=None, description="关联标准 Run ID", examples=["880e8400-e29b-41d4-a716-446655440000"])
    pending_interrupt_run_id: str | None = Field(
        default=None,
        description="当前待人工处理的中断所属运行 ID（主运行或委派子运行）",
        examples=[None],
    )
    pending_interrupt_kind: str | None = Field(
        default=None,
        description="当前待人工处理的中断类型：tool_approval / user_question",
        examples=[None],
    )
    result_summary: str | None = Field(default=None, description="助手最终输出摘要", examples=["今日共整理 5 条行业动态..."])
    broadcast_message_seq: int | None = Field(default=None, description="协作空间时间线关联播报消息序号", examples=[None, 42])
    is_read: bool = Field(description="用户在站内收件箱是否已读", examples=[False])


class AutomationDispatchPageOut(BaseModel):
    """单条自动化的触发历史分页响应。"""

    items: list[AutomationDispatchOut] = Field(description="当前页触发记录列表", examples=[[]])
    total: int = Field(description="匹配总数", examples=[0])
    page: int = Field(description="当前页码", examples=[1])
    page_size: int = Field(description="每页数量", examples=[20])


class AutomationInboxPageOut(AutomationDispatchPageOut):
    """跨全部自动化的站内运行收件箱分页响应（含去重角标计数）。"""

    unread_count: int = Field(default=0, description="当前用户收件箱未读总数", examples=[0])
    waiting_approval_count: int = Field(default=0, description="当前用户待审批触发总数", examples=[0])
    attention_count: int = Field(default=0, description="去重后的需关注总数（未读或待审批的并集）", examples=[0])


class AutomationInboxSummaryOut(BaseModel):
    """左侧导航角标使用的轻量收件箱计数响应。"""

    unread_count: int = Field(description="未读触发记录数", examples=[2])
    waiting_approval_count: int = Field(description="当前待审批记录数", examples=[1])
    attention_count: int = Field(description="去重后的需关注总数（未读或待审批的并集）", examples=[2])


class WebhookSecretRotateOut(BaseModel):
    """生成或轮换 Inbound Webhook 密钥响应（明文仅返回一次）。"""

    webhook: AutomationWebhookConfigOut = Field(
        description="更新后的公开 Webhook 接入配置",
        examples=[
            {
                "webhook_key": "wh_9f3c2a1b4d8e",
                "callback_path": "/api/v2/automations/webhooks/wh_9f3c2a1b4d8e",
                "auth_mode": "bearer_token",
                "header_name": "Authorization",
                "secret_hint": "ypwh_...9a2f",
                "has_secret": True,
            }
        ],
    )
    webhook_secret: str = Field(description="新签发的一次性明文密钥，请妥善保存", examples=["ypwh_example_secret_once"])
    version: int = Field(description="更新后的自动化乐观锁版本号", examples=[2])


class WebhookTriggerAcceptedOut(BaseModel):
    """Inbound Webhook 异步受理 202 响应。"""

    dispatch_id: str = Field(description="触发记录 ID", examples=["660e8400-e29b-41d4-a716-446655440000"])
    automation_id: str = Field(description="所属自动化 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    run_id: str | None = Field(default=None, description="已排队的标准 Run ID", examples=["880e8400-e29b-41d4-a716-446655440000"])
    dispatch_state: AutomationDispatchState = Field(description="受理后的派发状态", examples=[AutomationDispatchState.DISPATCHED])
    deduplicated: bool = Field(default=False, description="是否命中幂等投递键直接返回已有记录", examples=[False])


class StandingGrantRevokeIn(BaseModel):
    """撤销自动化常驻工具授权请求体。"""

    tool_id: int | None = Field(default=None, ge=1, description="指定撤销的工具 ID；留空表示撤销全部常驻授权", examples=[None, 12])
