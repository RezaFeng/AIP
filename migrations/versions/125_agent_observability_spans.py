# -*- coding: utf-8 -*-
"""新增智能体运行追踪 Span 表与 AgentRun.trace_id 列。

Revision ID: 125
Revises: 124
Create Date: 2026-12-12 00:15:00
"""

from alembic import op
import sqlalchemy as sa

revision = "125"
down_revision = "124"
branch_labels = None
depends_on = None


def _table_names(inspector) -> set[str]:
    return set(inspector.get_table_names())


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_agent_run" in tables:
        cols = _table_columns(inspector, "yp_agent_run")
        if "trace_id" not in cols:
            with op.batch_alter_table("yp_agent_run") as batch_op:
                batch_op.add_column(
                    sa.Column(
                        "trace_id",
                        sa.String(32),
                        nullable=True,
                        comment="W3C 分布式追踪 Trace ID（主子运行自动继承）",
                    )
                )
        idxs = _table_indexes(inspector, "yp_agent_run")
        if "ix_yp_agent_run_trace_id" not in idxs:
            op.create_index("ix_yp_agent_run_trace_id", "yp_agent_run", ["trace_id"])

    if "yp_agent_run_span" not in tables:
        op.create_table(
            "yp_agent_run_span",
            sa.Column("id", sa.String(36), primary_key=True, comment="Span 记录主键 ID"),
            sa.Column("trace_id", sa.String(32), nullable=False, comment="W3C 分布式追踪 Trace ID"),
            sa.Column("span_id", sa.String(16), nullable=False, comment="W3C Span ID"),
            sa.Column("parent_span_id", sa.String(16), nullable=True, comment="父 Span ID"),
            sa.Column("run_id", sa.String(36), nullable=False, comment="所属运行 ID"),
            sa.Column("parent_run_id", sa.String(36), nullable=True, comment="父运行 ID"),
            sa.Column("session_id", sa.String(36), nullable=True, comment="所属会话 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="运行所属用户 ID"),
            sa.Column("agent_id", sa.Integer(), nullable=True, comment="关联智能体 ID"),
            sa.Column("automation_id", sa.String(36), nullable=True, comment="关联自动化规则 ID"),
            sa.Column("span_kind", sa.String(24), nullable=False, comment="Span 语义类别（run/model/tool/compaction/guard/interrupt/subagent）"),
            sa.Column("name", sa.String(128), nullable=False, comment="Span 展示名称"),
            sa.Column("step_index", sa.Integer(), nullable=True, comment="图执行步骤序号"),
            sa.Column("status", sa.String(16), nullable=False, comment="Span 执行状态（running/ok/error/cancelled/interrupted）"),
            sa.Column("failure_code", sa.String(64), nullable=True, comment="脱敏故障类别编码"),
            sa.Column("started_at_ms", sa.BigInteger(), nullable=False, comment="开始时间戳（毫秒）"),
            sa.Column("ended_at_ms", sa.BigInteger(), nullable=True, comment="结束时间戳（毫秒）"),
            sa.Column("duration_ms", sa.Integer(), nullable=True, comment="持续耗时（毫秒）"),
            sa.Column("ttft_ms", sa.Integer(), nullable=True, comment="模型首字响应延迟（毫秒）"),
            sa.Column("model_id", sa.Integer(), nullable=True, comment="实际服务模型 ID"),
            sa.Column("provider_id", sa.Integer(), nullable=True, comment="实际服务供应商 ID"),
            sa.Column("model_name", sa.String(128), nullable=True, comment="实际服务模型名称"),
            sa.Column("input_tokens", sa.Integer(), nullable=True, comment="输入 Token 数"),
            sa.Column("output_tokens", sa.Integer(), nullable=True, comment="输出 Token 数"),
            sa.Column("cached_input_tokens", sa.Integer(), nullable=True, comment="缓存命中输入 Token 数"),
            sa.Column("reasoning_tokens", sa.Integer(), nullable=True, comment="推理思考 Token 数"),
            sa.Column("total_tokens", sa.Integer(), nullable=True, comment="总 Token 数"),
            sa.Column("tool_call_id", sa.String(36), nullable=True, comment="关联工具调用 ID"),
            sa.Column("call_kind", sa.String(16), nullable=True, comment="调用资源类型（tool/mcp/skill/plan）"),
            sa.Column("checkpoint_id", sa.String(128), nullable=True, comment="关联检查点 ID"),
            sa.Column("forkable", sa.Boolean(), nullable=False, server_default=sa.false(), comment="该步骤检查点是否允许直接分叉回放"),
            sa.Column("start_event_seq", sa.Integer(), nullable=True, comment="关联运行事件起始序号"),
            sa.Column("end_event_seq", sa.Integer(), nullable=True, comment="关联运行事件结束序号"),
            sa.Column("attributes", sa.JSON(), nullable=True, comment="脱敏扩展属性载荷"),
            comment="智能体运行追踪 Span 表",
        )

    inspector = sa.inspect(bind)
    if "yp_agent_run_span" in _table_names(inspector):
        span_idxs = _table_indexes(inspector, "yp_agent_run_span")
        for idx_name, columns in (
            ("ix_yp_run_span_run_started", ["run_id", "started_at_ms"]),
            ("ix_yp_run_span_trace_started", ["trace_id", "started_at_ms"]),
            ("ix_yp_run_span_owner_kind_started", ["owner_id", "span_kind", "started_at_ms"]),
            ("ix_yp_run_span_kind_started", ["span_kind", "started_at_ms"]),
            ("ix_yp_run_span_run_checkpoint", ["run_id", "checkpoint_id"]),
        ):
            if idx_name not in span_idxs:
                op.create_index(idx_name, "yp_agent_run_span", columns)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_agent_run_span" in tables:
        span_idxs = _table_indexes(inspector, "yp_agent_run_span")
        for idx_name in (
            "ix_yp_run_span_run_checkpoint",
            "ix_yp_run_span_kind_started",
            "ix_yp_run_span_owner_kind_started",
            "ix_yp_run_span_trace_started",
            "ix_yp_run_span_run_started",
        ):
            if idx_name in span_idxs:
                op.drop_index(idx_name, table_name="yp_agent_run_span")
        op.drop_table("yp_agent_run_span")

    if "yp_agent_run" in tables:
        idxs = _table_indexes(inspector, "yp_agent_run")
        if "ix_yp_agent_run_trace_id" in idxs:
            op.drop_index("ix_yp_agent_run_trace_id", table_name="yp_agent_run")
        cols = _table_columns(inspector, "yp_agent_run")
        if "trace_id" in cols:
            with op.batch_alter_table("yp_agent_run") as batch_op:
                batch_op.drop_column("trace_id")
