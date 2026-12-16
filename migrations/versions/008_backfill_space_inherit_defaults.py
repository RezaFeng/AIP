# -*- coding: utf-8 -*-
"""回填存量协作空间群助手权限档位与入驻智能体审批策略的历史默认值为 inherit（跟随群默认）。

Revision ID: 008
Revises: 007
Create Date: 2026-12-16 09:50:00
"""

from collections.abc import Sequence

from alembic import op

revision: str = "008"
down_revision: str | Sequence[str] | None = "007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        "UPDATE yp_collab_space SET assistant_access_tier = 'inherit' "
        "WHERE assistant_access_tier = 'controlled_write'"
    )
    op.execute(
        "UPDATE yp_collab_space_agent SET approval_policy = 'inherit' "
        "WHERE approval_policy = 'trigger_user'"
    )


def downgrade() -> None:
    op.execute(
        "UPDATE yp_collab_space_agent SET approval_policy = 'trigger_user' "
        "WHERE approval_policy = 'inherit'"
    )
    op.execute(
        "UPDATE yp_collab_space SET assistant_access_tier = 'controlled_write' "
        "WHERE assistant_access_tier = 'inherit'"
    )
