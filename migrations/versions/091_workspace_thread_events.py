# -*- coding: utf-8 -*-

"""新增工作区主对话领域事件表 yp_workspace_thread_event 及 event_seq 列。"""

from alembic import op
import sqlalchemy as sa

revision = "091"
down_revision = "090"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """升级工作区主对话事件序号列并创建持久领域事件表。"""
    op.add_column(
        "yp_workspace_thread",
        sa.Column("event_seq", sa.BigInteger(), nullable=False, server_default="0", comment="主对话领域事件单调序号"),
    )
    op.create_table(
        "yp_workspace_thread_event",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("thread_id", sa.String(36), nullable=False, comment="主对话 ID"),
        sa.Column("sequence", sa.BigInteger(), nullable=False, comment="主对话内单调事件序号"),
        sa.Column("turn", sa.Integer(), nullable=True, comment="关联主轮次序号"),
        sa.Column("event_type", sa.String(48), nullable=False, comment="工作区领域事件类型"),
        sa.Column("payload", sa.JSON(), nullable=True, comment="工作区事件附加摘要"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="事件创建时间"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("thread_id", "sequence", name="uq_yp_ws_thread_event_seq"),
        comment="工作区主对话领域事件表",
    )
    op.create_index("ix_yp_ws_thread_event_thread_seq", "yp_workspace_thread_event", ["thread_id", "sequence"], unique=False)


def downgrade() -> None:
    """删除工作区领域事件表并回退 yp_workspace_thread.event_seq 列。"""
    op.drop_index("ix_yp_ws_thread_event_thread_seq", table_name="yp_workspace_thread_event")
    op.drop_table("yp_workspace_thread_event")
    with op.batch_alter_table("yp_workspace_thread") as batch_op:
        batch_op.drop_column("event_seq")
