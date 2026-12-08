from alembic import op
import sqlalchemy as sa

revision = "103"
down_revision = "102"
branch_labels = None
depends_on = None

DROP_TABLES = ("yp_skill_template",)

DROP_COLUMNS = (
    ("yp_run_skill", "required_report"),
    ("yp_agent_run", "publish_answer_artifact"),
    ("yp_agent_run", "answer_artifact_retry_at"),
    ("yp_artifact", "template_source"),
)


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())
    for table_name in DROP_TABLES:
        if table_name in existing_tables:
            op.drop_table(table_name)
    for table_name, column_name in DROP_COLUMNS:
        if table_name not in existing_tables:
            continue
        columns = {col["name"] for col in inspector.get_columns(table_name)}
        if column_name in columns:
            with op.batch_alter_table(table_name) as batch_op:
                batch_op.drop_column(column_name)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())
    if "yp_skill_template" not in existing_tables:
        op.create_table(
            "yp_skill_template",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column("create_time", sa.DateTime(), nullable=True),
            sa.Column("update_time", sa.DateTime(), nullable=True),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=True),
            sa.Column("is_deleted", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("status", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("skill_id", sa.Integer(), nullable=False),
            sa.Column("skill_version", sa.Integer(), nullable=False),
            sa.Column("template_key", sa.String(length=255), nullable=False),
            sa.Column("artifact_id", sa.String(length=36), nullable=False),
            sa.Column("fields_schema", sa.JSON(), nullable=False),
            sa.Column("delivery_mode", sa.String(length=16), nullable=False, server_default="required"),
            sa.Column("filename_pattern", sa.String(length=255), nullable=True),
            sa.UniqueConstraint("skill_id", "skill_version", "template_key", name="uq_yp_skill_template_key"),
        )
    restore_columns = (
        ("yp_run_skill", sa.Column("required_report", sa.Boolean(), nullable=False, server_default=sa.false())),
        ("yp_agent_run", sa.Column("publish_answer_artifact", sa.Boolean(), nullable=False, server_default=sa.false())),
        ("yp_agent_run", sa.Column("answer_artifact_retry_at", sa.DateTime(), nullable=True)),
        ("yp_artifact", sa.Column("template_source", sa.JSON(), nullable=True)),
    )
    for table_name, column in restore_columns:
        if table_name not in existing_tables:
            continue
        columns = {col["name"] for col in inspector.get_columns(table_name)}
        if column.name not in columns:
            with op.batch_alter_table(table_name) as batch_op:
                batch_op.add_column(column)
