# -*- coding: utf-8 -*-
"""智能体运行分布式追踪 Span ORM 模型。"""

from sqlalchemy import BigInteger, Boolean, Index, Integer, JSON, String, false
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel


class AgentRunSpan(CustomBaseModel):
    __table_name__ = "agent_run_span"
    __table_args__ = (
        Index("ix_yp_run_span_run_started", "run_id", "started_at_ms"),
        Index("ix_yp_run_span_trace_started", "trace_id", "started_at_ms"),
        Index("ix_yp_run_span_owner_kind_started", "owner_id", "span_kind", "started_at_ms"),
        Index("ix_yp_run_span_kind_started", "span_kind", "started_at_ms"),
        Index("ix_yp_run_span_run_checkpoint", "run_id", "checkpoint_id"),
        {
            "comment": "智能体运行追踪 Span 表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="Span 记录主键 ID")
    trace_id: Mapped[str] = mapped_column(String(32), nullable=False, comment="W3C 分布式追踪 Trace ID")
    span_id: Mapped[str] = mapped_column(String(16), nullable=False, comment="W3C Span ID")
    parent_span_id: Mapped[str | None] = mapped_column(String(16), nullable=True, comment="父 Span ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="所属运行 ID")
    parent_run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="父运行 ID")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="所属会话 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="运行所属用户 ID")
    agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联智能体 ID")
    automation_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="关联自动化规则 ID")
    span_kind: Mapped[str] = mapped_column(String(24), nullable=False, comment="Span 语义类别（run/model/tool/compaction/guard/interrupt/subagent）")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="Span 展示名称")
    step_index: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="图执行步骤序号")
    status: Mapped[str] = mapped_column(String(16), nullable=False, comment="Span 执行状态（running/ok/error/cancelled/interrupted）")
    failure_code: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="脱敏故障类别编码")
    started_at_ms: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="开始时间戳（毫秒）")
    ended_at_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="结束时间戳（毫秒）")
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="持续耗时（毫秒）")
    ttft_ms: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="模型首字响应延迟（毫秒）")
    model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="实际服务模型 ID")
    provider_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="实际服务供应商 ID")
    model_name: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="实际服务模型名称")
    input_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="输入 Token 数")
    output_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="输出 Token 数")
    cached_input_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="缓存命中输入 Token 数")
    reasoning_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="推理思考 Token 数")
    total_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="总 Token 数")
    tool_call_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="关联工具调用 ID")
    call_kind: Mapped[str | None] = mapped_column(String(16), nullable=True, comment="调用资源类型（tool/mcp/skill/plan）")
    checkpoint_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="关联检查点 ID")
    forkable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="该步骤检查点是否允许直接分叉回放")
    start_event_seq: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联运行事件起始序号")
    end_event_seq: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联运行事件结束序号")
    attributes: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="脱敏扩展属性载荷")
