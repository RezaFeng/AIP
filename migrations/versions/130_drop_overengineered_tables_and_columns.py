# -*- coding: utf-8 -*-
"""删除过度设计的 DB 并发锁表、4态调用审计表、专有公开投影缓存表以及遗留 graph_interrupt_id 列。

Revision ID: 130
Revises: 129
Create Date: 2026-12-12 17:15:00
"""

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime

revision = "130"
down_revision = "129"
branch_labels = None
depends_on = None

_DROPPED_TABLES = (
    "yp_tool_execution_lease",
    "yp_tool_execution_gate",
    "yp_tool_invocation",
    "yp_agent_run_public_history",
)


def _table_names(inspector) -> set[str]:
    return set(inspector.get_table_names())


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def _audit_columns() -> list[sa.Column]:
    return [
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0", comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, server_default="1", comment="状态(通用字段)"),
    ]


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    for table_name in _DROPPED_TABLES:
        if table_name in tables:
            op.drop_table(table_name)

    if "yp_run_interrupt" in tables and "graph_interrupt_id" in _table_columns(inspector, "yp_run_interrupt"):
        with op.batch_alter_table("yp_run_interrupt") as batch:
            batch.drop_column("graph_interrupt_id")


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_run_interrupt" in tables and "graph_interrupt_id" not in _table_columns(inspector, "yp_run_interrupt"):
        with op.batch_alter_table("yp_run_interrupt") as batch:
            batch.add_column(sa.Column("graph_interrupt_id", sa.String(128), nullable=True, comment="运行时中断关联 ID"))

    if "yp_agent_run_public_history" not in tables:
        op.create_table(
            "yp_agent_run_public_history",
            sa.Column("run_id", sa.String(36), primary_key=True, comment="所属业务 Run"),
            sa.Column("event_seq", sa.Integer(), nullable=False, comment="公开消息覆盖的源事件上界"),
            sa.Column("projection_version", sa.Integer(), nullable=False, comment="公开投影实现版本"),
            sa.Column("messages", sa.JSON(), nullable=False, comment="仅从公开事件投影得到的协议消息"),
            comment="运行公开消息投影缓存",
        )

    if "yp_tool_invocation" not in tables:
        op.create_table(
            "yp_tool_invocation",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("run_id", sa.String(36), nullable=False, comment="所属运行 ID"),
            sa.Column("call_id", sa.String(36), nullable=False, comment="单次工具调用唯一标识"),
            sa.Column("tool_id", sa.Integer(), nullable=True, comment="脚本工具 ID（非脚本工具为空）"),
            sa.Column("tool_version", sa.Integer(), nullable=True, comment="脚本工具版本号"),
            sa.Column("mcp_connection_id", sa.Integer(), nullable=True, comment="MCP 连接 ID（非 MCP 工具为空）"),
            sa.Column("mcp_tool_name", sa.String(128), nullable=True, comment="MCP 远端工具名称"),
            sa.Column("state", sa.String(24), nullable=False, comment="调用执行审计状态"),
            sa.Column("arguments_hash", sa.String(64), nullable=False, comment="脱敏调用参数紧凑 JSON 摘要"),
            sa.Column("failure_code", sa.String(32), nullable=True, comment="受控脱敏失败原因码"),
            *_audit_columns(),
            sa.UniqueConstraint("run_id", "call_id", name="uq_yp_tool_invocation_call"),
            comment="工具调用审计记录",
        )
        op.create_index("ix_yp_tool_invocation_run_id", "yp_tool_invocation", ["run_id"])
        op.create_index("ix_yp_tool_invocation_mcp_connection_id", "yp_tool_invocation", ["mcp_connection_id"])

    if "yp_tool_execution_gate" not in tables:
        op.create_table(
            "yp_tool_execution_gate",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("revision", sa.Integer(), nullable=False, comment="容量闸门串行化修订号"),
            comment="工具并发容量判定闸门",
        )

    if "yp_tool_execution_lease" not in tables:
        op.create_table(
            "yp_tool_execution_lease",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("token", sa.String(36), nullable=False, unique=True, comment="资源并发租约唯一令牌"),
            sa.Column("kind", sa.String(24), nullable=False, comment="租约资源类型"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="占用租约的用户 ID"),
            sa.Column("run_id", sa.String(36), nullable=True, comment="关联运行 ID"),
            sa.Column("expires_at", ShanghaiDateTime(), nullable=False, comment="租约自动过期时间"),
            *_audit_columns(),
            comment="工具调用与依赖准备资源租约",
        )
        idxs = _table_indexes(sa.inspect(bind), "yp_tool_execution_lease")
        for col_name in ("kind", "owner_id", "run_id", "expires_at"):
            idx_name = f"ix_yp_tool_execution_lease_{col_name}"
            if idx_name not in idxs:
                op.create_index(idx_name, "yp_tool_execution_lease", [col_name])
