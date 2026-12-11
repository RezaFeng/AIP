# -*- coding: utf-8 -*-
"""清理 Agent 可观测与模型调用诊断遗留结构：删除 yp_model_call_record 表及 yp_agent_run.context_budget 列。

Revision ID: 118
Revises: 117
Create Date: 2026-12-11 18:10:00
"""

from alembic import op
import sqlalchemy as sa

revision = "118"
down_revision = "117"
branch_labels = None
depends_on = None


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    if "yp_model_call_record" in tables:
        existing_indexes = _table_indexes(inspector, "yp_model_call_record")
        for idx_name in (
            "ix_yp_model_call_record_run_id",
            "ix_yp_model_call_record_model_id",
            "ix_yp_model_call_record_provider_id",
            "ix_yp_model_call_record_actor_id",
        ):
            if idx_name in existing_indexes:
                op.drop_index(idx_name, table_name="yp_model_call_record")
        op.drop_table("yp_model_call_record")

    if "yp_agent_run" in tables:
        run_cols = {col["name"] for col in inspector.get_columns("yp_agent_run")}
        if "context_budget" in run_cols:
            with op.batch_alter_table("yp_agent_run") as batch_op:
                batch_op.drop_column("context_budget")


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    if "yp_agent_run" in tables:
        run_cols = {col["name"] for col in inspector.get_columns("yp_agent_run")}
        if "context_budget" not in run_cols:
            with op.batch_alter_table("yp_agent_run") as batch_op:
                batch_op.add_column(
                    sa.Column(
                        "context_budget",
                        sa.JSON(none_as_null=True),
                        nullable=True,
                        comment="最后模型请求的脱敏上下文预算分解",
                    )
                )

    if "yp_model_call_record" not in tables:
        op.create_table(
            "yp_model_call_record",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True, comment="主键 ID"),
            sa.Column("actor_id", sa.Integer(), nullable=False, comment="发起调用的用户 ID"),
            sa.Column("provider_id", sa.Integer(), nullable=False, comment="调用时的供应商连接 ID"),
            sa.Column("model_id", sa.Integer(), nullable=False, comment="调用时的模型 ID"),
            sa.Column("run_id", sa.String(36), nullable=True, comment="关联运行 ID"),
            sa.Column("external_id", sa.String(255), nullable=False, comment="调用时的供应商模型 ID"),
            sa.Column("call_type", sa.String(32), nullable=False, comment="调用类型"),
            sa.Column("available", sa.Boolean(), nullable=False, comment="调用是否成功"),
            sa.Column("latency_ms", sa.Integer(), nullable=False, comment="调用耗时毫秒数"),
            sa.Column("ttft_ms", sa.Integer(), nullable=True, comment="首字节响应耗时毫秒数"),
            sa.Column("upstream_status_code", sa.Integer(), nullable=True, comment="上游 HTTP 状态码"),
            sa.Column("failure", sa.String(32), nullable=True, comment="脱敏后的故障类别"),
            sa.Column("input_tokens", sa.Integer(), nullable=True, comment="上游报告的输入 Token 数"),
            sa.Column("output_tokens", sa.Integer(), nullable=True, comment="上游报告的输出 Token 数"),
            sa.Column("cached_input_tokens", sa.Integer(), nullable=True, comment="上游报告的 KV-Cache 命中输入 Token 数"),
            sa.Column("reasoning_tokens", sa.Integer(), nullable=True, comment="上游报告的思考推理 Token 数"),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
            sa.Column("is_deleted", sa.BigInteger(), comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), comment="状态(通用字段)"),
            comment="模型调用诊断记录表",
        )
        op.create_index("ix_yp_model_call_record_actor_id", "yp_model_call_record", ["actor_id"])
        op.create_index("ix_yp_model_call_record_provider_id", "yp_model_call_record", ["provider_id"])
        op.create_index("ix_yp_model_call_record_model_id", "yp_model_call_record", ["model_id"])
        op.create_index("ix_yp_model_call_record_run_id", "yp_model_call_record", ["run_id"])
