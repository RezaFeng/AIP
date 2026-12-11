"""移除供应商连接表多余的 verify_ssl 开关列（默认遵循系统标准 TLS 证书校验）。

Revision ID: 116
Revises: 115
Create Date: 2026-12-11 08:10:00
"""

from alembic import op
import sqlalchemy as sa

revision = "116"
down_revision = "115"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    cols = {col["name"] for col in inspector.get_columns("yp_provider_connection")}
    if "verify_ssl" in cols:
        with op.batch_alter_table("yp_provider_connection") as batch_op:
            batch_op.drop_column("verify_ssl")


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    cols = {col["name"] for col in inspector.get_columns("yp_provider_connection")}
    if "verify_ssl" not in cols:
        with op.batch_alter_table("yp_provider_connection") as batch_op:
            batch_op.add_column(
                sa.Column(
                    "verify_ssl",
                    sa.Boolean(),
                    nullable=False,
                    server_default=sa.true(),
                    comment="是否校验证书链",
                )
            )
