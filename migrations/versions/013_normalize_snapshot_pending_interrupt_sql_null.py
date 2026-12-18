"""normalize RunStepSnapshot.pending_interrupt_json JSON null literals to SQL NULL

Revision ID: 013
Revises: 012
Create Date: 2026-12-18 19:00:00.000000
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

revision: str = "013"
down_revision: str | Sequence[str] | None = "012"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    dialect = bind.dialect.name
    if dialect == "postgresql":
        op.execute(sa.text("SET LOCAL app.bypass_rls = 'on'"))
        op.execute(
            sa.text(
                "UPDATE yp_run_step_snapshot "
                "SET pending_interrupt_json = NULL "
                "WHERE pending_interrupt_json IS NOT NULL "
                "AND json_typeof(pending_interrupt_json) = 'null'"
            )
        )
    elif dialect == "sqlite":
        op.execute(
            sa.text(
                "UPDATE yp_run_step_snapshot "
                "SET pending_interrupt_json = NULL "
                "WHERE pending_interrupt_json IS NOT NULL "
                "AND json_type(pending_interrupt_json) = 'null'"
            )
        )


def downgrade() -> None:
    # 规范化 JSON null 为 SQL NULL 属于无损数据清洗，降级安全空操作。
    pass
