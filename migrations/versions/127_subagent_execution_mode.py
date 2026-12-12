# -*- coding: utf-8 -*-
"""为 yp_agent_run 新增 execution_mode 字段以区分同步委派与独立后台异步子代理。

Revision ID: 127
Revises: 126
Create Date: 2026-12-12 12:45:00
"""

from alembic import op
import sqlalchemy as sa

revision = "127"
down_revision = "126"
branch_labels = None
depends_on = None

TABLE = "yp_agent_run"
COLUMN = "execution_mode"


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if COLUMN not in _table_columns(inspector, TABLE):
        op.add_column(
            TABLE,
            sa.Column(
                COLUMN,
                sa.String(length=16),
                nullable=False,
                server_default="sync",
                comment="执行编排模式：sync（随父轮次同步）或 background（独立后台异步）",
            ),
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if COLUMN in _table_columns(inspector, TABLE):
        op.drop_column(TABLE, COLUMN)
