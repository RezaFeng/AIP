# -*- coding: utf-8 -*-
"""新增单库事务运行步骤快照表 yp_run_step_snapshot。

Revision ID: 129
Revises: 128
Create Date: 2026-12-12 13:50:00
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import mysql

revision = "129"
down_revision = "128"
branch_labels = None
depends_on = None

_TABLE_NAME = "yp_run_step_snapshot"


def _table_names(inspector) -> set[str]:
    return set(inspector.get_table_names())


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if _TABLE_NAME not in tables:
        op.create_table(
            _TABLE_NAME,
            sa.Column("id", sa.String(64), primary_key=True, comment="步骤快照 ID（即检查点 ID）"),
            sa.Column("thread_id", sa.String(128), nullable=False, comment="所属对话或运行线程 ID"),
            sa.Column("run_id", sa.String(64), nullable=False, comment="所属运行 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="快照所属用户 ID"),
            sa.Column("parent_checkpoint_id", sa.String(64), nullable=True, comment="前驱步骤快照 ID"),
            sa.Column("node_name", sa.String(32), nullable=False, comment="产出该快照的运行节点名"),
            sa.Column("step_index", sa.Integer(), nullable=False, server_default="0", comment="运行内单调步骤序号"),
            sa.Column(
                "messages_json",
                sa.Text().with_variant(mysql.LONGTEXT(), "mysql"),
                nullable=False,
                comment="Pydantic AI ModelMessagesTypeAdapter 序列化的完整消息历史 JSON",
            ),
            sa.Column(
                "state_json",
                sa.JSON(),
                nullable=False,
                comment="步骤运行状态快照（摘要、延迟工具、技能状态、任务清单与防死循环状态）",
            ),
            sa.Column(
                "pending_interrupt_json",
                sa.JSON(),
                nullable=True,
                comment="待恢复中断结构化载荷（非空表示运行挂起于此检查点）",
            ),
            sa.Column("metadata_json", sa.JSON(), nullable=True, comment="步骤快照扩展元信息"),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0", comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1", comment="状态(通用字段)"),
            comment="智能体运行单库事务步骤快照表",
        )

    inspector = sa.inspect(bind)
    if _TABLE_NAME in _table_names(inspector):
        idxs = _table_indexes(inspector, _TABLE_NAME)
        for idx_name, columns in (
            ("ix_yp_run_step_snapshot_thread_id", ["thread_id"]),
            ("ix_yp_run_step_snapshot_run_id", ["run_id"]),
            ("ix_yp_run_step_snapshot_owner_id", ["owner_id"]),
            ("ix_yp_run_step_snapshot_thread_created_id", ["thread_id", "create_time", "id"]),
            ("ix_yp_run_step_snapshot_run_step", ["run_id", "step_index"]),
        ):
            if idx_name not in idxs:
                op.create_index(idx_name, _TABLE_NAME, columns)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if _TABLE_NAME not in _table_names(inspector):
        return
    idxs = _table_indexes(inspector, _TABLE_NAME)
    for idx_name in (
        "ix_yp_run_step_snapshot_run_step",
        "ix_yp_run_step_snapshot_thread_created_id",
        "ix_yp_run_step_snapshot_owner_id",
        "ix_yp_run_step_snapshot_run_id",
        "ix_yp_run_step_snapshot_thread_id",
    ):
        if idx_name in idxs:
            op.drop_index(idx_name, table_name=_TABLE_NAME)
    op.drop_table(_TABLE_NAME)
