# -*- coding: utf-8 -*-
"""清理自动化冗余前缀索引与重复的 Webhook 鉴权配置列（统一以 trigger_config 为单一真相源）。

Revision ID: 124
Revises: 123
Create Date: 2026-12-11 23:45:00
"""

from alembic import op
import sqlalchemy as sa

revision = "124"
down_revision = "123"
branch_labels = None
depends_on = None


def _table_names(inspector) -> set[str]:
    return set(inspector.get_table_names())


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_automation" in tables:
        idxs = _table_indexes(inspector, "yp_automation")
        if "ix_yp_automation_owner_id" in idxs:
            op.drop_index("ix_yp_automation_owner_id", table_name="yp_automation")
        cols = _table_columns(inspector, "yp_automation")
        drop_cols = [col for col in ("webhook_auth_mode", "webhook_header_name") if col in cols]
        if drop_cols:
            with op.batch_alter_table("yp_automation") as batch_op:
                for col in drop_cols:
                    batch_op.drop_column(col)

    if "yp_automation_dispatch" in tables:
        idxs = _table_indexes(inspector, "yp_automation_dispatch")
        for idx_name in ("ix_yp_automation_dispatch_automation_id", "ix_yp_automation_dispatch_owner_id"):
            if idx_name in idxs:
                op.drop_index(idx_name, table_name="yp_automation_dispatch")


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_automation_dispatch" in tables:
        idxs = _table_indexes(inspector, "yp_automation_dispatch")
        if "ix_yp_automation_dispatch_automation_id" not in idxs:
            op.create_index("ix_yp_automation_dispatch_automation_id", "yp_automation_dispatch", ["automation_id"])
        if "ix_yp_automation_dispatch_owner_id" not in idxs:
            op.create_index("ix_yp_automation_dispatch_owner_id", "yp_automation_dispatch", ["owner_id"])

    if "yp_automation" in tables:
        cols = _table_columns(inspector, "yp_automation")
        with op.batch_alter_table("yp_automation") as batch_op:
            if "webhook_auth_mode" not in cols:
                batch_op.add_column(
                    sa.Column("webhook_auth_mode", sa.String(24), nullable=True, comment="Inbound Webhook 鉴权模式：bearer_token / hmac_sha256")
                )
            if "webhook_header_name" not in cols:
                batch_op.add_column(
                    sa.Column("webhook_header_name", sa.String(64), nullable=True, comment="Header Token 模式可选自定义请求头名称")
                )
        idxs = _table_indexes(inspector, "yp_automation")
        if "ix_yp_automation_owner_id" not in idxs:
            op.create_index("ix_yp_automation_owner_id", "yp_automation", ["owner_id"])
