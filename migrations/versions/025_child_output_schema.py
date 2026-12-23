"""Persist delegated output contracts across attempts."""

from alembic import op
import sqlalchemy as sa

revision = "025"
down_revision = "024"


def upgrade() -> None:
    op.add_column("yp_agent_run", sa.Column("output_schema", sa.JSON(), nullable=True, comment="子代理最终答复 JSON Schema"))


def downgrade() -> None:
    op.drop_column("yp_agent_run", "output_schema")
