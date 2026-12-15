# -*- coding: utf-8 -*-
"""统一 MCP 连接、Agent 绑定与协作空间工具权限为三档（read_only / controlled_write / auto_approve）并新增群默认与智能感知权限列。

Revision ID: 003
Revises: 002
Create Date: 2026-12-15 09:30:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "003"
down_revision: str | Sequence[str] | None = "002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "yp_collab_space",
        sa.Column(
            "default_access_tier",
            sa.String(length=24),
            nullable=False,
            server_default="controlled_write",
            comment="空间默认工具权限档位：read_only / controlled_write / auto_approve",
        ),
    )
    op.add_column(
        "yp_collab_space",
        sa.Column(
            "ambient_access_tier",
            sa.String(length=24),
            nullable=False,
            server_default="inherit",
            comment="空间智能感知（AMBIENT）触发时的工具权限档位上限：inherit / controlled_write / read_only",
        ),
    )

    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.alter_column(
            "approval_mode",
            existing_type=sa.String(length=16),
            type_=sa.String(length=24),
            existing_nullable=False,
            server_default="controlled_write",
        )
    with op.batch_alter_table("yp_agent_mcp_connection") as batch_op:
        batch_op.alter_column(
            "approval_mode",
            existing_type=sa.String(length=16),
            type_=sa.String(length=24),
            existing_nullable=False,
            server_default="inherit",
        )

    op.execute(
        "UPDATE yp_mcp_connection SET approval_mode = 'controlled_write' "
        "WHERE approval_mode IN ('always', 'writes')"
    )
    op.execute(
        "UPDATE yp_mcp_connection SET approval_mode = 'auto_approve' "
        "WHERE approval_mode = 'never'"
    )
    op.execute(
        "UPDATE yp_agent_mcp_connection SET approval_mode = 'controlled_write' "
        "WHERE approval_mode IN ('always', 'writes')"
    )
    op.execute(
        "UPDATE yp_agent_mcp_connection SET approval_mode = 'auto_approve' "
        "WHERE approval_mode = 'never'"
    )

    with op.batch_alter_table("yp_collab_space") as batch_op:
        batch_op.alter_column(
            "assistant_access_tier",
            existing_type=sa.String(length=24),
            existing_nullable=False,
            server_default="inherit",
        )
    with op.batch_alter_table("yp_collab_space_agent") as batch_op:
        batch_op.alter_column(
            "access_tier",
            existing_type=sa.String(length=24),
            existing_nullable=False,
            server_default="inherit",
        )


def downgrade() -> None:
    with op.batch_alter_table("yp_collab_space_agent") as batch_op:
        batch_op.alter_column(
            "access_tier",
            existing_type=sa.String(length=24),
            existing_nullable=False,
            server_default="read_only",
        )
    with op.batch_alter_table("yp_collab_space") as batch_op:
        batch_op.alter_column(
            "assistant_access_tier",
            existing_type=sa.String(length=24),
            existing_nullable=False,
            server_default="controlled_write",
        )

    op.execute(
        "UPDATE yp_agent_mcp_connection SET approval_mode = 'writes' "
        "WHERE approval_mode IN ('controlled_write', 'read_only')"
    )
    op.execute(
        "UPDATE yp_agent_mcp_connection SET approval_mode = 'never' "
        "WHERE approval_mode = 'auto_approve'"
    )
    op.execute(
        "UPDATE yp_mcp_connection SET approval_mode = 'writes' "
        "WHERE approval_mode IN ('controlled_write', 'read_only')"
    )
    op.execute(
        "UPDATE yp_mcp_connection SET approval_mode = 'never' "
        "WHERE approval_mode = 'auto_approve'"
    )

    with op.batch_alter_table("yp_agent_mcp_connection") as batch_op:
        batch_op.alter_column(
            "approval_mode",
            existing_type=sa.String(length=24),
            type_=sa.String(length=16),
            existing_nullable=False,
            server_default=None,
        )
    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.alter_column(
            "approval_mode",
            existing_type=sa.String(length=24),
            type_=sa.String(length=16),
            existing_nullable=False,
            server_default=None,
        )

    op.drop_column("yp_collab_space", "ambient_access_tier")
    op.drop_column("yp_collab_space", "default_access_tier")
