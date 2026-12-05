# -*- coding: utf-8 -*-

"""为 yp_workspace_thread 新增逻辑删除保留期与清理完成列及复合索引。"""

from alembic import op
import sqlalchemy as sa

revision = "093"
down_revision = "092"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """增加逻辑删除时间戳与物理清理完成标记，并为既有已删记录回填 deleted_at。"""
    op.add_column(
        "yp_workspace_thread",
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="逻辑删除时间"),
    )
    op.add_column(
        "yp_workspace_thread",
        sa.Column("purged_at", sa.DateTime(timezone=True), nullable=True, comment="关联派发与预算物理清理时间"),
    )
    op.execute(sa.text("UPDATE yp_workspace_thread SET deleted_at = updated_at WHERE is_deleted = 1 AND deleted_at IS NULL"))
    op.create_index(
        "ix_yp_workspace_thread_deleted_purge",
        "yp_workspace_thread",
        ["is_deleted", "purged_at", "deleted_at"],
        unique=False,
    )


def downgrade() -> None:
    """回退删除保留清理索引与列。"""
    op.drop_index("ix_yp_workspace_thread_deleted_purge", table_name="yp_workspace_thread")
    with op.batch_alter_table("yp_workspace_thread") as batch_op:
        batch_op.drop_column("purged_at")
        batch_op.drop_column("deleted_at")
