"""add annotations column to loom_agent_run_message and loom_collab_message

Revision ID: 003
Revises: 002
Create Date: 2026-12-24
"""

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = "003"
down_revision = "002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "loom_agent_run_message",
        sa.Column(
            "annotations",
            sa.JSON(),
            nullable=False,
            server_default=sa.text("'[]'"),
            comment="消息附带的交付物结构化批注列表（含定位与原文摘录快照）",
        ),
    )
    op.add_column(
        "loom_collab_message",
        sa.Column(
            "annotations",
            sa.JSON(),
            nullable=False,
            server_default=sa.text("'[]'"),
            comment="群消息附带的交付物结构化批注列表（含定位与原文摘录快照）",
        ),
    )


def downgrade() -> None:
    with op.batch_alter_table("loom_collab_message") as batch_op:
        batch_op.drop_column("annotations")
    with op.batch_alter_table("loom_agent_run_message") as batch_op:
        batch_op.drop_column("annotations")
