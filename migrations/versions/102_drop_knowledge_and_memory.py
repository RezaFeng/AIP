from alembic import op
import sqlalchemy as sa

revision = "102"
down_revision = "101"
branch_labels = None
depends_on = None

DROP_TABLES = (
    "yp_knowledge_retrieval",
    "yp_run_knowledge_base",
    "yp_agent_knowledge_base",
    "yp_knowledge_job",
    "yp_knowledge_enrichment_cache",
    "yp_knowledge_chunk",
    "yp_knowledge_index",
    "yp_knowledge_document_version",
    "yp_knowledge_document",
    "yp_knowledge_share",
    "yp_knowledge_base",
    "yp_memory_extraction_job",
    "yp_personal_memory_version",
    "yp_personal_memory",
    "yp_memory_extraction_agent",
    "yp_memory_settings",
)

DROP_COLUMNS = (
    ("yp_agent_config", "knowledge_mode"),
    ("yp_agent_run", "agent_knowledge_mode"),
    ("yp_model_catalog", "embedding_dimensions"),
)


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        op.execute(sa.text("DROP TABLE IF EXISTS yp_knowledge_fts"))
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
    raise NotImplementedError("migration 102 is irreversible")
