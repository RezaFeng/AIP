"""替换 yp_agent_run_span 冗余索引为热路径复合索引

Revision ID: 128
Revises: 127
Create Date: 2026-12-12 00:00:00
"""

from alembic import op

revision = "128"
down_revision = "127"
branch_labels = None
depends_on = None

_TABLE_NAME = "yp_agent_run_span"


def upgrade() -> None:
    op.drop_index("ix_yp_run_span_trace_started", table_name=_TABLE_NAME)
    op.drop_index("ix_yp_run_span_owner_kind_started", table_name=_TABLE_NAME)
    op.drop_index("ix_yp_run_span_kind_started", table_name=_TABLE_NAME)
    op.drop_index("ix_yp_run_span_run_checkpoint", table_name=_TABLE_NAME)

    op.create_index("ix_yp_run_span_owner_started", _TABLE_NAME, ["owner_id", "started_at_ms"])
    op.create_index("ix_yp_run_span_started", _TABLE_NAME, ["started_at_ms"])


def downgrade() -> None:
    op.drop_index("ix_yp_run_span_started", table_name=_TABLE_NAME)
    op.drop_index("ix_yp_run_span_owner_started", table_name=_TABLE_NAME)

    op.create_index("ix_yp_run_span_trace_started", _TABLE_NAME, ["trace_id", "started_at_ms"])
    op.create_index(
        "ix_yp_run_span_owner_kind_started",
        _TABLE_NAME,
        ["owner_id", "span_kind", "started_at_ms"],
    )
    op.create_index("ix_yp_run_span_kind_started", _TABLE_NAME, ["span_kind", "started_at_ms"])
    op.create_index("ix_yp_run_span_run_checkpoint", _TABLE_NAME, ["run_id", "checkpoint_id"])
