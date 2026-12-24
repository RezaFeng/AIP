"""add display_name to loom_skill and loom_mcp_connection_tool

Revision ID: 002
Revises: 001
Create Date: 2026-12-24
"""

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = "002"
down_revision = "001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "loom_skill",
        sa.Column(
            "display_name",
            sa.String(length=128),
            nullable=True,
            comment="Skill 用户自定义显示名称（可含中英文）；空值时回退 name",
        ),
    )
    op.add_column(
        "loom_mcp_connection_tool",
        sa.Column(
            "display_name",
            sa.String(length=128),
            nullable=True,
            comment="MCP 工具用户自定义显示名称（可含中英文）；空值时回退远端标题或 remote_name",
        ),
    )


def downgrade() -> None:
    with op.batch_alter_table("loom_mcp_connection_tool") as batch_op:
        batch_op.drop_column("display_name")
    with op.batch_alter_table("loom_skill") as batch_op:
        batch_op.drop_column("display_name")
