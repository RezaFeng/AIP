# -*- coding: utf-8 -*-
"""协作空间单员审批人策略默认改为 inherit（跟随群默认审批策略），与 access_tier 对称。

Revision ID: 004
Revises: 003
Create Date: 2026-12-15 13:30:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "004"
down_revision: str | Sequence[str] | None = "003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("yp_collab_space_agent") as batch_op:
        batch_op.alter_column(
            "approval_policy",
            existing_type=sa.String(length=24),
            existing_nullable=False,
            server_default="inherit",
        )


def downgrade() -> None:
    op.execute(
        "UPDATE yp_collab_space_agent SET approval_policy = 'trigger_user' "
        "WHERE approval_policy = 'inherit'"
    )
    with op.batch_alter_table("yp_collab_space_agent") as batch_op:
        batch_op.alter_column(
            "approval_policy",
            existing_type=sa.String(length=24),
            existing_nullable=False,
            server_default="trigger_user",
        )
