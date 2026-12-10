"""补齐产物高频查询与配额覆盖索引、新增独立用户配额锁表并清理废弃 source_artifact_id 列。

Revision ID: 113
Revises: 112
Create Date: 2026-12-10 23:25:00
"""

from alembic import op
import sqlalchemy as sa

revision = "113"
down_revision = "112"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. 清理 yp_run_artifact_read 历史重复记录，再施加唯一约束与反查索引
    op.execute(
        sa.text(
            """
            DELETE FROM yp_run_artifact_read
            WHERE id NOT IN (
                SELECT min_id FROM (
                    SELECT MIN(id) AS min_id
                    FROM yp_run_artifact_read
                    GROUP BY run_id, source_artifact_id
                ) AS keep_rows
            )
            """
        )
    )
    with op.batch_alter_table("yp_run_artifact_read") as batch_op:
        batch_op.create_unique_constraint("uq_yp_run_artifact_read_run_source", ["run_id", "source_artifact_id"])
    op.create_index("ix_yp_run_artifact_read_source_artifact_id", "yp_run_artifact_read", ["source_artifact_id"])

    # 2. 为 yp_agent_message_attachment 增加 artifact_id 索引
    op.create_index("ix_yp_agent_message_attachment_artifact_id", "yp_agent_message_attachment", ["artifact_id"])

    # 3. 新增独立用户配额并发协调锁表
    op.create_table(
        "yp_artifact_owner_lock",
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="文件所属用户 ID"),
        sa.PrimaryKeyConstraint("owner_id"),
        comment="文件配额并发协调锁表",
    )

    # 4. 清理 yp_artifact 废弃列 source_artifact_id 并补齐复合索引
    with op.batch_alter_table("yp_artifact") as batch_op:
        batch_op.drop_column("source_artifact_id")
    op.create_index("ix_yp_artifact_state_expires", "yp_artifact", ["state", "expires_at"])
    op.create_index("ix_yp_artifact_owner_quota", "yp_artifact", ["owner_id", "state", "is_deleted", "expires_at", "byte_size"])
    op.create_index("ix_yp_artifact_owner_sha256", "yp_artifact", ["owner_id", "sha256"])
    op.create_index("ix_yp_artifact_owner_filename", "yp_artifact", ["owner_id", "filename"])


def downgrade() -> None:
    op.drop_index("ix_yp_artifact_owner_filename", table_name="yp_artifact")
    op.drop_index("ix_yp_artifact_owner_sha256", table_name="yp_artifact")
    op.drop_index("ix_yp_artifact_owner_quota", table_name="yp_artifact")
    op.drop_index("ix_yp_artifact_state_expires", table_name="yp_artifact")
    with op.batch_alter_table("yp_artifact") as batch_op:
        batch_op.add_column(sa.Column("source_artifact_id", sa.String(length=36), nullable=True, comment="生成产物的来源文件 ID"))

    op.drop_table("yp_artifact_owner_lock")

    op.drop_index("ix_yp_agent_message_attachment_artifact_id", table_name="yp_agent_message_attachment")

    op.drop_index("ix_yp_run_artifact_read_source_artifact_id", table_name="yp_run_artifact_read")
    with op.batch_alter_table("yp_run_artifact_read") as batch_op:
        batch_op.drop_constraint("uq_yp_run_artifact_read_run_source", type_="unique")
