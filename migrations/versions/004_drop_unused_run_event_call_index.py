"""drop unused ix_run_event_run_call_type_seq index on loom_agent_run_event

Revision ID: 004
Revises: 003
Create Date: 2026-12-25
"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "004"
down_revision = "003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_index("ix_run_event_run_call_type_seq", table_name="loom_agent_run_event")


def downgrade() -> None:
    op.create_index(
        "ix_run_event_run_call_type_seq",
        "loom_agent_run_event",
        ["run_id", "tool_call_id", "event_type", "sequence"],
        unique=False,
    )
