# -*- coding: utf-8 -*-
"""统一持久化运行中断请求与用户处置结果。"""

from datetime import datetime

from sqlalchemy import Integer, JSON, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.run import InterruptKind, InterruptState
from app.models.base import CustomBaseModel, ShanghaiDateTime


class RunInterrupt(CustomBaseModel):
    __table_name__ = "run_interrupt"
    __table_args__ = (
        UniqueConstraint("run_id", "checkpoint_id", name="uq_yp_run_interrupt_run_checkpoint"),
        {
            "comment": "运行人工中断请求表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="中断请求 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="中断所属用户 ID")
    checkpoint_id: Mapped[str] = mapped_column(String(128), nullable=False, comment="中断对应的检查点 ID")
    graph_interrupt_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="LangGraph 原生中断 ID")
    ag_ui_run_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="中断恢复请求的新 AG-UI 协议运行 ID")
    kind: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=InterruptKind.TOOL_APPROVAL,
        server_default=InterruptKind.TOOL_APPROVAL,
        comment="中断类型",
    )
    payload: Mapped[dict] = mapped_column(JSON, nullable=False, comment="按中断类型存储的结构化上下文载荷")
    resolution: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="用户提交的结构化处置结果")
    state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=InterruptState.PENDING,
        comment="中断状态：pending、resolved、cancelled 或 expired",
    )
    expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="中断到期时间，空值表示等待用户决定")
    resolved_by: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="作出处置决定的用户 ID")
    resolved_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="中断处置时间")
