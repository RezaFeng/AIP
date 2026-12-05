# -*- coding: utf-8 -*-

"""为 yp_agent_session 与 yp_workspace_thread 增加工作区复合查询索引。"""

from alembic import op

revision = "088"
down_revision = "087"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """建立会话轮次与工作区目录排序复合索引。"""
    op.create_index(
        "ix_yp_agent_session_workspace_thread_turn",
        "yp_agent_session",
        ["workspace_thread_id", "workspace_turn"],
        unique=False,
    )
    op.create_index(
        "ix_yp_workspace_thread_owner_list",
        "yp_workspace_thread",
        ["owner_id", "is_deleted", "archived", "updated_at", "id"],
        unique=False,
    )


def downgrade() -> None:
    """移除工作区复合查询索引。"""
    op.drop_index("ix_yp_workspace_thread_owner_list", table_name="yp_workspace_thread")
    op.drop_index("ix_yp_agent_session_workspace_thread_turn", table_name="yp_agent_session")
