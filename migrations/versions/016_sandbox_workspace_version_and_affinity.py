# -*- coding: utf-8 -*-
"""在 yp_sandbox_lease 新增工作区已提交版本、本地卷节点亲和标识与内容清单摘要（Stage 3A）。

Revision ID: 016
Revises: 015
Create Date: 2026-12-19 03:00:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from migrations.helpers import enable_pg_bypass_rls

revision: str = "016"
down_revision: str | Sequence[str] | None = "015"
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

    add_version = not _has_column(bind, _TABLE_NAME, "workspace_version")
    add_node_id = not _has_column(bind, _TABLE_NAME, "workspace_node_id")
    add_manifest_sha = not _has_column(bind, _TABLE_NAME, "workspace_manifest_sha256")
    if add_version or add_node_id or add_manifest_sha:
        with op.batch_alter_table(_TABLE_NAME) as batch_op:
            if add_version:
                batch_op.add_column(
                    sa.Column(
                        "workspace_version",
                        sa.Integer(),
                        nullable=False,
                        server_default="0",
                        comment="工作区已提交单调版本号（用于跨进程提交检查与跨节点恢复校验）",
                    )
                )
            if add_node_id:
                batch_op.add_column(
                    sa.Column(
                        "workspace_node_id",
                        sa.String(length=128),
                        nullable=True,
                        comment="本地持久化工作区卷所在宿主节点亲和标识",
                    )
                )
            if add_manifest_sha:
                batch_op.add_column(
                    sa.Column(
                        "workspace_manifest_sha256",
                        sa.String(length=64),
                        nullable=True,
                        comment="工作区最近一次已提交内容清单 SHA-256 摘要",
                    )
                )


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    drop_manifest_sha = _has_column(bind, _TABLE_NAME, "workspace_manifest_sha256")
    drop_node_id = _has_column(bind, _TABLE_NAME, "workspace_node_id")
    drop_version = _has_column(bind, _TABLE_NAME, "workspace_version")
    if drop_manifest_sha or drop_node_id or drop_version:
        with op.batch_alter_table(_TABLE_NAME) as batch_op:
            if drop_manifest_sha:
                batch_op.drop_column("workspace_manifest_sha256")
            if drop_node_id:
                batch_op.drop_column("workspace_node_id")
            if drop_version:
                batch_op.drop_column("workspace_version")
