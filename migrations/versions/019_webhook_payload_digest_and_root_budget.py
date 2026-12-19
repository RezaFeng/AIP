# -*- coding: utf-8 -*-
"""新增自动化 Webhook 完整载荷摘要列与根任务累计预算持久化账本列（1-P1-02 / 4-P1-01）。

Revision ID: 019
Revises: 018
Create Date: 2026-12-19 11:00:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from migrations.helpers import enable_pg_bypass_rls

revision: str = "019"
down_revision: str | Sequence[str] | None = "018"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    inspector = sa.inspect(bind)
    if table_name not in inspector.get_table_names():
        return False
    return any(col["name"] == column_name for col in inspector.get_columns(table_name))


def upgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    if not _has_column(bind, "yp_automation_dispatch", "webhook_payload_sha256"):
        with op.batch_alter_table("yp_automation_dispatch") as batch_op:
            batch_op.add_column(
                sa.Column(
                    "webhook_payload_sha256",
                    sa.String(length=64),
                    nullable=True,
                    comment="Inbound Webhook 截断前规范化完整载荷 SHA-256 摘要",
                )
            )

    if not _has_column(bind, "yp_agent_run", "root_budget_state"):
        with op.batch_alter_table("yp_agent_run") as batch_op:
            batch_op.add_column(
                sa.Column(
                    "root_budget_state",
                    sa.JSON(none_as_null=True),
                    nullable=True,
                    comment="根任务跨尝试累计预算账本快照（settled/reserved/unknown_pending/settled_actions）",
                )
            )


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    if _has_column(bind, "yp_agent_run", "root_budget_state"):
        with op.batch_alter_table("yp_agent_run") as batch_op:
            batch_op.drop_column("root_budget_state")

    if _has_column(bind, "yp_automation_dispatch", "webhook_payload_sha256"):
        with op.batch_alter_table("yp_automation_dispatch") as batch_op:
            batch_op.drop_column("webhook_payload_sha256")
