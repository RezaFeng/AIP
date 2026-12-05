# -*- coding: utf-8 -*-

"""移除 yp_agent_run 中废弃的 enable_text_artifact_tool 列。"""

from alembic import op
import sqlalchemy as sa

revision = "091"
down_revision = "090"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """删除 yp_agent_run.enable_text_artifact_tool 列。"""
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("enable_text_artifact_tool")


def downgrade() -> None:
    """恢复 yp_agent_run.enable_text_artifact_tool 列。"""
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.add_column(
            sa.Column(
                "enable_text_artifact_tool",
                sa.Boolean(),
                nullable=False,
                server_default="0",
                comment="是否启用需审批的文本文件读取工具",
            )
        )
