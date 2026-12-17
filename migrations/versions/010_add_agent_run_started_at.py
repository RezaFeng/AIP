# -*- coding: utf-8 -*-
"""AgentRun 表新增可空 started_at 列记录首次进入执行态时间（PG/SQLite 双兼容）。

Revision ID: 010
Revises: 009
Create Date: 2026-12-17 09:30:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime

revision: str = "010"
down_revision: str | Sequence[str] | None = "009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE_NAME = "yp_agent_run"
_COLUMN_NAME = "started_at"
_COLUMN_COMMENT = "运行首次进入执行态（running）的时间"


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    inspector = sa.inspect(bind)
    if table_name not in inspector.get_table_names():
        return False
    return any(col["name"] == column_name for col in inspector.get_columns(table_name))


def upgrade() -> None:
    bind = op.get_bind()
    if _has_column(bind, _TABLE_NAME, _COLUMN_NAME):
        return
    op.add_column(
        _TABLE_NAME,
        sa.Column(
            _COLUMN_NAME,
            ShanghaiDateTime(),
            nullable=True,
            comment=_COLUMN_COMMENT,
        ),
    )


def downgrade() -> None:
    bind = op.get_bind()
    if not _has_column(bind, _TABLE_NAME, _COLUMN_NAME):
        return
    op.drop_column(_TABLE_NAME, _COLUMN_NAME)
