# -*- coding: utf-8 -*-
"""为 yp_agent_run 新增 trigger_source 发起源字段及 (session_id, thread_id, create_time, id) 复合索引。

Revision ID: 121
Revises: 120
Create Date: 2026-12-11 21:30:00
"""

from alembic import op
import sqlalchemy as sa

revision = "121"
down_revision = "120"
branch_labels = None
depends_on = None

TABLE = "yp_agent_run"
COLUMN = "trigger_source"
INDEX_NAME = "ix_yp_agent_run_session_thread_created"


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE not in set(inspector.get_table_names()):
        return
    if COLUMN not in _table_columns(inspector, TABLE):
        with op.batch_alter_table(TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    COLUMN,
                    sa.String(length=16),
                    nullable=False,
                    server_default="user",
                    comment="运行发起源：user 主会话输入、delegation 主控委派、user_direct 用户直聊子代理",
                )
            )
        op.execute(sa.text(f"UPDATE {TABLE} SET {COLUMN} = 'delegation' WHERE parent_run_id IS NOT NULL"))
    if INDEX_NAME not in _table_indexes(inspector, TABLE):
        op.create_index(INDEX_NAME, TABLE, ["session_id", "thread_id", "create_time", "id"], unique=False)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE not in set(inspector.get_table_names()):
        return
    if INDEX_NAME in _table_indexes(inspector, TABLE):
        op.drop_index(INDEX_NAME, table_name=TABLE)
    if COLUMN in _table_columns(inspector, TABLE):
        with op.batch_alter_table(TABLE) as batch_op:
            batch_op.drop_column(COLUMN)
