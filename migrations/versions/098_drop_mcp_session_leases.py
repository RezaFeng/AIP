from alembic import op
import sqlalchemy as sa

revision = "098"
down_revision = "097"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    run_columns = {col["name"] for col in inspector.get_columns("yp_agent_run")}
    run_indexes = {idx["name"] for idx in inspector.get_indexes("yp_agent_run")}
    with op.batch_alter_table("yp_agent_run") as batch:
        if "ix_yp_agent_run_mcp_worker_id" in run_indexes:
            batch.drop_index("ix_yp_agent_run_mcp_worker_id")
        if "mcp_owner_expires_at" in run_columns:
            batch.drop_column("mcp_owner_expires_at")
        if "mcp_worker_id" in run_columns:
            batch.drop_column("mcp_worker_id")
    if inspector.has_table("yp_run_mcp_session_lease"):
        op.drop_table("yp_run_mcp_session_lease")


def downgrade() -> None:
    op.create_table(
        "yp_run_mcp_session_lease",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("run_id", sa.String(36), nullable=False),
        sa.Column("encrypted_payload", sa.Text(), nullable=False),
        sa.Column("retired", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True),
        sa.Column("status", sa.BigInteger(), nullable=True),
    )
    op.create_index("ix_yp_run_mcp_session_lease_run_id", "yp_run_mcp_session_lease", ["run_id"])
    with op.batch_alter_table("yp_agent_run") as batch:
        batch.add_column(sa.Column("mcp_worker_id", sa.String(36), nullable=True))
        batch.add_column(sa.Column("mcp_owner_expires_at", sa.DateTime(timezone=True), nullable=True))
        batch.create_index("ix_yp_agent_run_mcp_worker_id", ["mcp_worker_id"])
