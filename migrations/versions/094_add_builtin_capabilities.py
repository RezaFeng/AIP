# -*- coding: utf-8 -*-

"""为 yp_agent_config 与 yp_agent_run 新增内置能力列表及其运行快照列。"""

import sqlalchemy as sa
from alembic import op

revision = "094"
down_revision = "093"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """新增 builtin_capabilities 与 agent_builtin_capabilities 列并回填默认值。"""
    op.add_column(
        "yp_agent_config",
        sa.Column("builtin_capabilities", sa.JSON(), nullable=True, comment="Agent 启用的平台内置能力列表"),
    )
    op.add_column(
        "yp_agent_run",
        sa.Column("agent_builtin_capabilities", sa.JSON(), nullable=True, comment="提交时固定的平台内置能力快照"),
    )
    agent_config = sa.table("yp_agent_config", sa.column("builtin_capabilities", sa.JSON()))
    agent_run = sa.table("yp_agent_run", sa.column("agent_builtin_capabilities", sa.JSON()))
    default_capabilities = ["code_execution"]
    op.execute(agent_config.update().where(agent_config.c.builtin_capabilities.is_(None)).values(builtin_capabilities=default_capabilities))
    op.execute(agent_run.update().where(agent_run.c.agent_builtin_capabilities.is_(None)).values(agent_builtin_capabilities=default_capabilities))
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.alter_column("builtin_capabilities", existing_type=sa.JSON(), nullable=False)
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.alter_column("agent_builtin_capabilities", existing_type=sa.JSON(), nullable=False)


def downgrade() -> None:
    """移除 yp_agent_run.agent_builtin_capabilities 与 yp_agent_config.builtin_capabilities。"""
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("agent_builtin_capabilities")
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_column("builtin_capabilities")
