# -*- coding: utf-8 -*-

"""为 yp_agent_run 新增动态任务清单快照列 task_list。"""

from alembic import op
import sqlalchemy as sa

revision = "090"
down_revision = "089"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """在 yp_agent_run 新增可空的 task_list JSON 列。"""
    op.add_column("yp_agent_run", sa.Column("task_list", sa.JSON(), nullable=True, comment="运行期动态任务清单最新快照"))


def downgrade() -> None:
    """回退 yp_agent_run.task_list 列。"""
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("task_list")
