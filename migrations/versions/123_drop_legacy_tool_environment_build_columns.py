# -*- coding: utf-8 -*-
"""清理已废弃的脚本工具动态依赖构建列与历史挂起状态。

Revision ID: 123
Revises: 122
Create Date: 2026-12-11 21:55:00
"""

from alembic import op
import sqlalchemy as sa

revision = "123"
down_revision = "122"
branch_labels = None
depends_on = None

TABLE = "yp_user_tool_version"
LEGACY_INDEXES = (
    "ix_yp_user_tool_version_environment_spec_hash",
    "ix_yp_user_tool_version_environment_key",
)
LEGACY_COLUMNS = (
    "environment_spec_hash",
    "environment_key",
    "environment_manifest",
    "environment_lease_token",
    "environment_lease_expires_at",
    "environment_attempts",
)


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE not in set(inspector.get_table_names()):
        return

    # 将早期动态依赖构建遗留的 pending/building 状态归一化为 ready/not_required，避免历史版本永久卡死
    bind.execute(
        sa.text(
            f"UPDATE {TABLE} "
            "SET environment_state = CASE "
            "WHEN requirements IS NULL OR CAST(requirements AS TEXT) IN ('[]', '') THEN 'not_required' "
            "ELSE 'ready' END "
            "WHERE environment_state IN ('pending', 'building')"
        )
    )

    existing_cols = _table_columns(inspector, TABLE)
    existing_idxs = _table_indexes(inspector, TABLE)
    to_drop_idxs = [idx for idx in LEGACY_INDEXES if idx in existing_idxs]
    to_drop_cols = [col for col in LEGACY_COLUMNS if col in existing_cols]
    if to_drop_idxs or to_drop_cols:
        with op.batch_alter_table(TABLE) as batch_op:
            for idx in to_drop_idxs:
                batch_op.drop_index(idx)
            for col in to_drop_cols:
                batch_op.drop_column(col)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if TABLE not in set(inspector.get_table_names()):
        return

    existing_cols = _table_columns(inspector, TABLE)
    existing_idxs = _table_indexes(inspector, TABLE)
    with op.batch_alter_table(TABLE) as batch_op:
        if "environment_spec_hash" not in existing_cols:
            batch_op.add_column(sa.Column("environment_spec_hash", sa.String(64), nullable=True, comment="依赖规格内容摘要"))
        if "environment_key" not in existing_cols:
            batch_op.add_column(sa.Column("environment_key", sa.String(64), nullable=True, comment="缓存环境目录键"))
        if "environment_manifest" not in existing_cols:
            batch_op.add_column(sa.Column("environment_manifest", sa.JSON(), nullable=True, comment="环境产物校验清单"))
        if "environment_lease_token" not in existing_cols:
            batch_op.add_column(sa.Column("environment_lease_token", sa.String(36), nullable=True, comment="依赖构建任务互斥租约令牌"))
        if "environment_lease_expires_at" not in existing_cols:
            batch_op.add_column(sa.Column("environment_lease_expires_at", sa.DateTime(), nullable=True, comment="依赖构建租约过期时间"))
        if "environment_attempts" not in existing_cols:
            batch_op.add_column(
                sa.Column("environment_attempts", sa.Integer(), nullable=False, server_default="0", comment="依赖环境累计准备尝试次数")
            )
        if "ix_yp_user_tool_version_environment_spec_hash" not in existing_idxs:
            batch_op.create_index("ix_yp_user_tool_version_environment_spec_hash", ["environment_spec_hash"])
        if "ix_yp_user_tool_version_environment_key" not in existing_idxs:
            batch_op.create_index("ix_yp_user_tool_version_environment_key", ["environment_key"])
