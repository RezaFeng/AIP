"""Persist delegated file contracts across attempts."""

from alembic import op
import sqlalchemy as sa

revision = "026"
down_revision = "025"


def upgrade() -> None:
    op.add_column("yp_agent_run", sa.Column("output_files", sa.JSON(), nullable=True, comment="子代理声明的交付路径"))


def downgrade() -> None:
    op.drop_column("yp_agent_run", "output_files")
