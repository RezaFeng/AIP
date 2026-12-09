# -*- coding: utf-8 -*-

from datetime import datetime
from uuid import uuid4

from sqlalchemy import Boolean, Index, Integer, JSON, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class OrchestrationThread(CustomBaseModel):
    __table_name__ = "orchestration_thread"
    __table_args__ = (
        UniqueConstraint("checkpoint_thread_id", name="uq_yp_orch_thread_checkpoint_tid"),
        Index("ix_yp_orchestration_thread_owner_list", "owner_id", "is_deleted", "archived", "updated_at", "id"),
        Index("ix_yp_orchestration_thread_deleted_purge", "is_deleted", "purged_at", "deleted_at"),
        {
            "comment": "多 Agent 编排对话主线程",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="编排主对话 ID")
    owner_id: Mapped[int] = mapped_column(Integer, index=True, nullable=False, comment="编排主对话所属用户 ID")
    title: Mapped[str] = mapped_column(String(128), nullable=False, comment="编排主对话标题")
    title_pending: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False, comment="是否等待首轮生成标题")
    archived: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False, comment="是否归档")
    is_deleted: Mapped[int] = mapped_column(Integer, default=0, nullable=False, comment="逻辑删除标记")
    model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="默认对话与主控编排模型 ID")
    version: Mapped[int] = mapped_column(Integer, default=1, nullable=False, comment="线程元数据与提交并发版本")
    turn_seq: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False, comment="已分配的最大单调轮次序号")
    checkpoint_thread_id: Mapped[str] = mapped_column(
        String(36),
        nullable=False,
        default=lambda: str(uuid4()),
        comment="主控编排专属检查点线程 ID",
    )
    committed_checkpoint_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="主控编排最近成功提交的检查点 ID")
    approval_policy: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="编排对话批准的 MCP 工具放行策略")
    approval_policy_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False, comment="审批放行策略并发版本")
    deleted_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="逻辑删除时间")
    purged_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="关联轮次与事件物理清理时间")
    updated_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        default=shanghai_now,
        onupdate=shanghai_now,
        nullable=False,
        comment="最近更新时间",
    )


class OrchestrationAgentLane(CustomBaseModel):
    __table_name__ = "orchestration_agent_lane"
    __table_args__ = (
        UniqueConstraint("orchestration_thread_id", "agent_id", name="uq_yp_orch_lane_thread_agent"),
        UniqueConstraint("checkpoint_thread_id", name="uq_yp_orch_lane_checkpoint_tid"),
        {
            "comment": "编排对话内指定 Agent 的持久检查点通道",
        },
    )

    __enable_auto_id__ = True
    __enable_audit_columns__ = False

    orchestration_thread_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="所属编排主对话 ID")
    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="指定智能体 ID")
    checkpoint_thread_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="该智能体通道专属检查点线程 ID")
    committed_checkpoint_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="最近成功提交的检查点 ID")


class OrchestrationTurn(CustomBaseModel):
    __table_name__ = "orchestration_turn"
    __table_args__ = (
        UniqueConstraint("thread_id", "request_id", name="uq_yp_orch_turn_request"),
        Index("ix_yp_orch_turn_coordination", "coordination"),
        {
            "comment": "编排对话轮次派发与协作记录",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    thread_id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="编排主对话 ID")
    turn: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="线程内单调轮次序号")
    request_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="客户端提交幂等 UUID")
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False, comment="完整请求摘要")
    mode: Mapped[str] = mapped_column(String(24), nullable=False, comment="协同模式")
    message: Mapped[str] = mapped_column(Text, nullable=False, comment="用户原始需求")
    lead_run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="主控编排或单轮主运行 ID")
    coordination: Mapped[str | None] = mapped_column(String(24), nullable=True, comment="待处理、已完成或已取消的协作状态")
    routing: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="路由决策、成员范围与工作流快照")
    summary: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="多方协作综合结论与交付来源摘要")


class OrchestrationEvent(CustomBaseModel):
    __table_name__ = "orchestration_event"
    __table_args__ = (
        Index("ix_yp_orch_event_thread_id_pk", "thread_id", "id"),
        {
            "comment": "编排对话可重放领域事件表",
        },
    )

    __enable_auto_id__ = True
    __enable_audit_columns__ = False

    thread_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="编排主对话 ID")
    turn: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联主轮次序号")
    event_type: Mapped[str] = mapped_column(String(48), nullable=False, comment="编排领域事件类型")
    payload: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="编排事件附加摘要")
    create_time: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        default=lambda: shanghai_now(naive=True),
        nullable=False,
        comment="事件创建时间",
    )
