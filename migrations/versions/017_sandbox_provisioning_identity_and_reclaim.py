# -*- coding: utf-8 -*-
"""在 yp_sandbox_lease 新增创建代次号、不可逆资源归属摘要标记与条件回收权列（Stage 3B）。

Revision ID: 017
Revises: 016
Create Date: 2026-12-19 03:30:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime
from migrations.helpers import enable_pg_bypass_rls

revision: str = "017"
down_revision: str | Sequence[str] | None = "016"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE_NAME = "yp_sandbox_lease"


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    inspector = sa.inspect(bind)
    if table_name not in inspector.get_table_names():
        return False
    return any(col["name"] == column_name for col in inspector.get_columns(table_name))


def upgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    add_gen = not _has_column(bind, _TABLE_NAME, "provisioning_generation")
    add_marker = not _has_column(bind, _TABLE_NAME, "resource_marker")
    add_reclaim_token = not _has_column(bind, _TABLE_NAME, "reclaim_token")
    add_reclaim_started = not _has_column(bind, _TABLE_NAME, "reclaim_started_at")
    if add_gen or add_marker or add_reclaim_token or add_reclaim_started:
        with op.batch_alter_table(_TABLE_NAME) as batch_op:
            if add_gen:
                batch_op.add_column(
                    sa.Column(
                        "provisioning_generation",
                        sa.Integer(),
                        nullable=False,
                        server_default="0",
                        comment="沙箱创建单调代次号（每次预创建原子递增，激活后持久保留以区分同租约行不同代次实例）",
                    )
                )
            if add_marker:
                batch_op.add_column(
                    sa.Column(
                        "resource_marker",
                        sa.String(length=64),
                        nullable=True,
                        comment="绑定远端计算实例与当前代次的不可逆 SHA-256 归属摘要标记",
                    )
                )
            if add_reclaim_token:
                batch_op.add_column(
                    sa.Column(
                        "reclaim_token",
                        sa.String(length=36),
                        nullable=True,
                        comment="对账 GC 条件回收权互斥令牌",
                    )
                )
            if add_reclaim_started:
                batch_op.add_column(
                    sa.Column(
                        "reclaim_started_at",
                        ShanghaiDateTime(),
                        nullable=True,
                        comment="对账 GC 取得条件回收权的时间戳",
                    )
                )


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    drop_reclaim_started = _has_column(bind, _TABLE_NAME, "reclaim_started_at")
    drop_reclaim_token = _has_column(bind, _TABLE_NAME, "reclaim_token")
    drop_marker = _has_column(bind, _TABLE_NAME, "resource_marker")
    drop_gen = _has_column(bind, _TABLE_NAME, "provisioning_generation")
    if drop_reclaim_started or drop_reclaim_token or drop_marker or drop_gen:
        with op.batch_alter_table(_TABLE_NAME) as batch_op:
            if drop_reclaim_started:
                batch_op.drop_column("reclaim_started_at")
            if drop_reclaim_token:
                batch_op.drop_column("reclaim_token")
            if drop_marker:
                batch_op.drop_column("resource_marker")
            if drop_gen:
                batch_op.drop_column("provisioning_generation")
