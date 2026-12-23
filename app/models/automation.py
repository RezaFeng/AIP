# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, Index, Integer, JSON, String, Text, UniqueConstraint, false
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.automation import (
    AutomationApprovalPolicy,
    AutomationDispatchState,
    AutomationSessionMode,
    AutomationState,
)
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class Automation(CustomBaseModel):
    __table_name__ = "automation"
    __table_args__ = (
        UniqueConstraint("webhook_key", name="uq_loom_automation_webhook_key"),
        Index("ix_loom_automation_owner_list", "owner_id", "is_deleted", "state", "update_time"),
        Index("ix_loom_automation_owner_project_list", "owner_id", "project_id", "is_deleted", "state", "update_time"),
        Index("ix_loom_automation_due_scan", "state", "is_deleted", "next_run_at"),
        {
            "comment": "用户持久化 Agent 自动化规则表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="自动化规则 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="自动化所属用户 ID")
    space_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联的协作空间 ID；空值表示个人自动化规则")
    project_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联的单人项目工作区 ID；空值表示未绑定项目工作区")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="自动化名称")
    description: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="自动化补充说明")
    prompt: Mapped[str] = mapped_column(Text, nullable=False, comment="触发时下发给目标智能体的执行指令")
    agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="绑定目标智能体 ID；空值表示使用平台默认主控智能体")
    model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="可选模型覆写 ID；空值继承目标智能体默认模型")
    trigger_type: Mapped[str] = mapped_column(String(24), nullable=False, comment="触发器插件类型：once / cron / interval / webhook")
    trigger_config: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="规范化后的触发器配置载荷")
    timezone: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="Asia/Shanghai",
        server_default="Asia/Shanghai",
        comment="调度计算使用的 IANA 时区名称",
    )
    session_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=AutomationSessionMode.FRESH.value,
        server_default=AutomationSessionMode.FRESH.value,
        comment="执行会话模式：fresh 每次新建隔离会话，reuse 复用自动化专属会话",
    )
    dedicated_session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="reuse 模式下绑定的专属会话 ID")
    source_session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="在对话内创建时记录的来源会话 ID（仅用于溯源）")
    approval_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=AutomationApprovalPolicy.WAIT_APPROVAL.value,
        server_default=AutomationApprovalPolicy.WAIT_APPROVAL.value,
        comment="无人值守写操作审批策略：wait_approval / deny_unapproved / auto_approve",
    )
    standing_grants: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="自动化级常驻工具免审批授权集合（Standing Grants）")
    standing_grants_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="常驻工具授权策略并发版本号")
    state: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=AutomationState.ACTIVE.value,
        server_default=AutomationState.ACTIVE.value,
        comment="自动化生命周期状态：active / paused / completed",
    )
    pause_reason: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        comment="暂停原因：manual / consecutive_failures / agent_deleted / owner_inactive",
    )
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="连续运行失败次数（用于自动熔断暂停）")
    next_run_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, index=True, comment="下次计划触发时间（上海时间）")
    last_triggered_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="最近一次触发时间（上海时间）")
    last_dispatch_status: Mapped[str | None] = mapped_column(String(24), nullable=True, comment="最近一次触发记录的状态快照")
    webhook_key: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="Inbound Webhook 不透明回调路径标识")
    webhook_secret_hash: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="Header Token 模式下的密钥 SHA-256 摘要")
    webhook_secret_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True, comment="HMAC-SHA256 模式下的 MultiFernet 加密签名密钥")
    webhook_secret_hint: Mapped[str | None] = mapped_column(String(16), nullable=True, comment="Webhook 密钥脱敏尾缀提示")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class AutomationDispatch(CustomBaseModel):
    __table_name__ = "automation_dispatch"
    __table_args__ = (
        UniqueConstraint("automation_id", "slot_key", name="uq_loom_automation_dispatch_slot"),
        Index("ix_loom_automation_dispatch_owner_inbox", "owner_id", "is_read", "dispatch_state", "triggered_at"),
        Index("ix_loom_automation_dispatch_auto_time", "automation_id", "triggered_at"),
        {
            "comment": "自动化单次触发与派发审计记录表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="触发记录 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    automation_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="所属自动化规则 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="触发记录所属用户 ID")
    trigger_source: Mapped[str] = mapped_column(String(24), nullable=False, comment="触发来源：schedule / manual / webhook")
    slot_key: Mapped[str] = mapped_column(String(128), nullable=False, comment="确定性幂等槽位键（防主备切换或重试重复派发）")
    scheduled_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="原计划触发时间（手动或 Webhook 触发可为空）")
    triggered_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, default=lambda: shanghai_now(naive=True), comment="实际触发派发时间")
    finished_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="关联运行进入终态的时间")
    dispatch_state: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=AutomationDispatchState.DISPATCHED.value,
        server_default=AutomationDispatchState.DISPATCHED.value,
        comment="派发记录状态：dispatched / running / waiting_approval / completed / failed / skipped / missed / cancelled",
    )
    reason_code: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="跳过、未命中或失败的机器可读原因码")
    error_message: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="脱敏错误或跳过说明")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联执行的会话 ID")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联执行的标准 Run ID")
    webhook_payload_excerpt: Mapped[str | None] = mapped_column(Text, nullable=True, comment="Inbound Webhook 脱敏隔离后的载荷文本快照")
    webhook_payload_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="Inbound Webhook 截断前规范化完整载荷 SHA-256 摘要")
    result_summary: Mapped[str | None] = mapped_column(String(1024), nullable=True, comment="助手最终输出摘要（用于站内收件箱快速预览）")
    broadcast_message_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="空间自动任务在群时间线关联播报的消息序号")
    is_read: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="用户在自动化收件箱是否已读")
