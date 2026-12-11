# -*- coding: utf-8 -*-
"""移除已废弃的运行事件诊断索引 ix_run_event_type_created。

Revision ID: 119
Revises: 118
Create Date: 2026-12-11 18:50:00
"""

from alembic import op
import sqlalchemy as sa

revision = "119"
down_revision = "118"
branch_labels = None
depends_on = None

TABLE = "yp_agent_run_event"
INDEX_NAME = "ix_run_event_type_created"


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE in set(inspector.get_table_names()):
        if INDEX_NAME in _table_indexes(inspector, TABLE):
            op.drop_index(INDEX_NAME, table_name=TABLE)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE in set(inspector.get_table_names()):
        if INDEX_NAME not in _table_indexes(inspector, TABLE):
            op.create_index(INDEX_NAME, TABLE, ["event_type", "create_time"])
