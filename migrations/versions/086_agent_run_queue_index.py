# -*- coding: utf-8 -*-

"""为 yp_agent_run 增加队列领取复合索引 (state, create_time, id)。"""

from alembic import op

revision = "086"
down_revision = "085"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """新增按状态与创建时间排序领取 Run 的复合索引。"""
    op.create_index("ix_yp_agent_run_state_created_id", "yp_agent_run", ["state", "create_time", "id"], unique=False)


def downgrade() -> None:
    """移除 yp_agent_run 的队列领取复合索引。"""
    op.drop_index("ix_yp_agent_run_state_created_id", table_name="yp_agent_run")
