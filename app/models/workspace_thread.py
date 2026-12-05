# -*- coding: utf-8 -*-
# @Time    : 2026-12-02 13:25:17
# @Author  : yangyuexiong
# @File    : workspace_thread.py

"""工作区私有主对话。"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import JSON, BigInteger, Boolean, Index, Integer, Numeric, String, Text, UniqueConstraint, false
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class WorkspaceThread(CustomBaseModel):
    __table_name__ = "workspace_thread"
    __table_args__ = (
        Index("ix_yp_workspace_thread_owner_list", "owner_id", "is_deleted", "archived", "updated_at", "id"),
        Index("ix_yp_workspace_thread_deleted_purge", "is_deleted", "purged_at", "deleted_at"),
        {
            "comment": "工作区私有主对话",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="主对话 ID")
    owner_id: Mapped[int] = mapped_column(Integer, index=True, comment="主对话所属用户 ID")
    title: Mapped[str] = mapped_column(String(128), comment="主对话标题")
    title_pending: Mapped[bool] = mapped_column(Boolean, default=True, comment="是否等待首轮生成标题")
    archived: Mapped[bool] = mapped_column(Boolean, default=False, comment="是否归档")
    is_deleted: Mapped[int] = mapped_column(Integer, default=0, comment="逻辑删除标记")
    model_id: Mapped[int | None] = mapped_column(Integer, comment="普通对话选定的模型 ID")
    version: Mapped[int] = mapped_column(Integer, default=1, comment="主对话提交版本")
    event_seq: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False, comment="主对话领域事件单调序号")
    deleted_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="逻辑删除时间")
    purged_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="关联派发与预算物理清理时间")
    updated_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), default=shanghai_now, onupdate=shanghai_now, comment="最近更新时间")


class WorkspaceThreadEvent(CustomBaseModel):
    """持久化可按游标重放的工作区主对话领域事件。"""

    __table_name__ = "workspace_thread_event"
    __table_args__ = (
        UniqueConstraint("thread_id", "sequence", name="uq_yp_ws_thread_event_seq"),
        Index("ix_yp_ws_thread_event_thread_seq", "thread_id", "sequence"),
        {
            "comment": "工作区主对话领域事件表",
        },
    )

    __enable_auto_id__ = True
    __enable_audit_columns__ = False

    thread_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="主对话 ID")
    sequence: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="主对话内单调事件序号")
    turn: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联主轮次序号")
    event_type: Mapped[str] = mapped_column(String(48), nullable=False, comment="工作区领域事件类型")
    payload: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="工作区事件附加摘要")
    create_time: Mapped[datetime] = mapped_column(ShanghaiDateTime(), default=lambda: shanghai_now(naive=True), nullable=False, comment="事件创建时间")


class WorkspaceDispatch(CustomBaseModel):
    __table_name__ = "workspace_dispatch"
    __table_args__ = (
        UniqueConstraint("thread_id", "request_id", name="uq_yp_workspace_dispatch_request"),
        Index("uq_yp_workspace_dispatch_fallback_run", "fallback_run_id", unique=True),
        Index("ix_yp_workspace_dispatch_coordination", "coordination", "lease_until"),
        {
            "comment": "主对话语义分发记录",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    thread_id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="主对话 ID")
    turn: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="主轮次序号")
    request_id: Mapped[str] = mapped_column(String(36), comment="客户端提交 UUID")
    fingerprint: Mapped[str] = mapped_column(String(64), comment="完整请求摘要")
    mode: Mapped[str] = mapped_column(String(24), comment="协同模式")
    message: Mapped[str] = mapped_column(Text, comment="用户原始问题")
    fallback_run_id: Mapped[str | None] = mapped_column(String(36), comment="普通对话使用的独立 Run ID")
    coordination: Mapped[str | None] = mapped_column(String(24), comment="待处理、已完成或已取消的协作状态")
    allow_followup: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false(), comment="是否允许本轮成员发起补证")
    routing: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), comment="路由版本、选中成员与历史引用")
    followup: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), comment="成员补证请求及追加任务记录")
    summary: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), comment="附来源的综合答复与缺项")
    lease_token: Mapped[str | None] = mapped_column(String(36), comment="汇总 Worker 的租约令牌")
    lease_until: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), comment="汇总租约截止时间")


class WorkspaceTurnBudget(CustomBaseModel):
    """按主对话版本固定供应商请求额度。"""

    __table_name__ = "workspace_turn_budget"
    __table_args__ = (
        {
            "comment": "工作区整轮模型请求额度",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    thread_id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="主对话 ID")
    turn: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="主轮次序号")
    max_calls: Mapped[int] = mapped_column(Integer, comment="模型请求数量上限")
    calls: Mapped[int] = mapped_column(Integer, default=0, comment="已预留的模型请求数量")
    max_routing_calls: Mapped[int] = mapped_column(Integer, default=8, server_default="8", comment="路由模型请求次数上限")
    routing_calls: Mapped[int] = mapped_column(Integer, default=0, server_default="0", comment="已预留的路由模型请求次数")
    max_tokens: Mapped[int | None] = mapped_column(BigInteger, comment="预留 Token 上限")
    reserved_tokens: Mapped[int] = mapped_column(BigInteger, default=0, comment="已预留 Token 上界")
    max_cost: Mapped[Decimal | None] = mapped_column(Numeric(24, 12), comment="预留估算成本上限")
    reserved_cost: Mapped[Decimal] = mapped_column(Numeric(24, 12), default=Decimal(0), comment="已预留估算成本上界")
    currency: Mapped[str] = mapped_column(String(3), comment="估算成本币种")


class WorkspaceBudgetReservation(CustomBaseModel):
    """按单次模型调用记录估算预留与实际用量结算流水。"""

    __table_name__ = "workspace_budget_reservation"
    __table_args__ = (
        Index("ix_yp_ws_budget_res_turn_state", "thread_id", "turn", "state"),
        {
            "comment": "工作区模型调用预算预留与结算流水",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(96), primary_key=True, comment="幂等预留流水标识")
    thread_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="主对话 ID")
    turn: Mapped[int] = mapped_column(Integer, nullable=False, comment="主轮次序号")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联运行 ID")
    call_scope: Mapped[str] = mapped_column(String(16), nullable=False, comment="调用阶段：routing、member 或 summary")
    state: Mapped[str] = mapped_column(String(24), nullable=False, comment="结算状态：pending、settled 或 finalized")
    reserved_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, comment="预留 Token")
    reserved_cost: Mapped[Decimal] = mapped_column(Numeric(24, 12), nullable=False, default=Decimal(0), comment="预留估算成本")
    actual_tokens: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="上游实际报告 Token")
    actual_cost: Mapped[Decimal | None] = mapped_column(Numeric(24, 12), nullable=True, comment="按实际用量重算成本")
