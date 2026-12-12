# -*- coding: utf-8 -*-
"""为 yp_artifact 新增 visibility 可见范围字段与 source_path 工作区源路径字段。

Revision ID: 126
Revises: 125
Create Date: 2026-12-12 12:30:00
"""

from alembic import op
import sqlalchemy as sa

revision = "126"
down_revision = "125"
branch_labels = None
depends_on = None

TABLE = "yp_artifact"


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    columns = _table_columns(inspector, TABLE)
    if "visibility" not in columns:
        op.add_column(
            TABLE,
            sa.Column(
                "visibility",
                sa.String(length=16),
                nullable=False,
                server_default="deliverable",
                comment="生成产物可见范围：deliverable（用户交付物）或 internal（内部交接）",
            ),
        )
    if "source_path" not in columns:
        op.add_column(
            TABLE,
            sa.Column(
                "source_path",
                sa.String(length=255),
                nullable=True,
                comment="工作区发布时的相对源路径，用于同轮编辑自动刷新暂存快照",
            ),
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    columns = _table_columns(inspector, TABLE)
    if "source_path" in columns:
        op.drop_column(TABLE, "source_path")
    if "visibility" in columns:
        op.drop_column(TABLE, "visibility")
