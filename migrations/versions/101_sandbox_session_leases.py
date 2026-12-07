from alembic import op
import sqlalchemy as sa

revision = "101"
down_revision = "100"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "yp_sandbox_lease" not in inspector.get_table_names():
        op.create_table(
            "yp_sandbox_lease",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False, server_default="0"),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False, server_default="0"),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1"),
            sa.Column("scope_key", sa.String(128), nullable=False),
            sa.Column("owner_id", sa.Integer(), nullable=False),
            sa.Column("session_id", sa.String(36), nullable=True),
            sa.Column("workspace_thread_id", sa.String(36), nullable=True),
            sa.Column("provider", sa.String(24), nullable=False),
            sa.Column("sandbox_id", sa.String(128), nullable=True),
            sa.Column("jupyter_context_id", sa.String(128), nullable=True),
            sa.Column("state", sa.String(24), nullable=False),
            sa.Column("snapshot_storage_key", sa.String(128), nullable=True),
            sa.Column("snapshot_sha256", sa.String(64), nullable=True),
            sa.Column("snapshot_bytes", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("synced_inputs", sa.JSON(), nullable=True),
            sa.Column("last_active_at", sa.DateTime(), nullable=False),
            sa.Column("idle_expires_at", sa.DateTime(), nullable=True),
            sa.UniqueConstraint("scope_key", name="uq_yp_sandbox_lease_scope_key"),
        )
        op.create_index("ix_yp_sandbox_lease_owner_id", "yp_sandbox_lease", ["owner_id"])
        op.create_index("ix_yp_sandbox_lease_session_id", "yp_sandbox_lease", ["session_id"])
        op.create_index("ix_yp_sandbox_lease_workspace_thread_id", "yp_sandbox_lease", ["workspace_thread_id"])
        op.create_index("ix_yp_sandbox_lease_state", "yp_sandbox_lease", ["state"])
        op.create_index("ix_yp_sandbox_lease_idle_expires_at", "yp_sandbox_lease", ["idle_expires_at"])
        op.create_index("ix_yp_sandbox_lease_state_idle", "yp_sandbox_lease", ["state", "idle_expires_at"])


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "yp_sandbox_lease" in inspector.get_table_names():
        op.drop_table("yp_sandbox_lease")
