# -*- coding: utf-8 -*-
"""移除已废弃的 yp_sandbox_lease.jupyter_context_id 列（统一为无状态 execd/bwrap 执行）。

Revision ID: 120
Revises: 119
Create Date: 2026-12-11 20:50:00
"""

from alembic import op
import sqlalchemy as sa

revision = "120"
down_revision = "119"
branch_labels = None
depends_on = None

TABLE = "yp_sandbox_lease"
COLUMN = "jupyter_context_id"


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE in set(inspector.get_table_names()) and COLUMN in _table_columns(inspector, TABLE):
        with op.batch_alter_table(TABLE) as batch_op:
            batch_op.drop_column(COLUMN)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE in set(inspector.get_table_names()) and COLUMN not in _table_columns(inspector, TABLE):
        with op.batch_alter_table(TABLE) as batch_op:
            batch_op.add_column(sa.Column(COLUMN, sa.String(128), nullable=True, comment="常驻 Python Jupyter 内核上下文 ID"))
