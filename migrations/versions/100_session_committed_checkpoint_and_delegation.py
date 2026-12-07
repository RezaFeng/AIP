from alembic import op
import sqlalchemy as sa

revision = "100"
down_revision = "099"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    columns = {col["name"] for col in inspector.get_columns("yp_agent_session")}
    if "committed_checkpoint_id" not in columns:
        op.add_column("yp_agent_session", sa.Column("committed_checkpoint_id", sa.String(128), nullable=True))

    sessions = bind.execute(sa.text("SELECT id, thread_id FROM yp_agent_session WHERE committed_checkpoint_id IS NULL")).fetchall()
    for session_id, thread_id in sessions:
        row = bind.execute(
            sa.text(
                "SELECT checkpoint_id FROM yp_agent_run "
                "WHERE session_id = :session_id AND thread_id = :thread_id "
                "AND state = 'completed' AND checkpoint_id IS NOT NULL "
                "ORDER BY create_time DESC, id DESC LIMIT 1"
            ),
            {"session_id": session_id, "thread_id": thread_id},
        ).first()
        if row is not None and row[0]:
            bind.execute(
                sa.text("UPDATE yp_agent_session SET committed_checkpoint_id = :ckpt WHERE id = :session_id"),
                {"ckpt": row[0], "session_id": session_id},
            )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    columns = {col["name"] for col in inspector.get_columns("yp_agent_session")}
    if "committed_checkpoint_id" in columns:
        with op.batch_alter_table("yp_agent_session") as batch_op:
            batch_op.drop_column("committed_checkpoint_id")
