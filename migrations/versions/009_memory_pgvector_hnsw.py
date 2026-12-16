# -*- coding: utf-8 -*-
"""记忆投影表升级原生 pgvector 向量列并创建常见维度 HNSW 余弦索引（PG/SQLite 双兼容）。

Revision ID: 009
Revises: 008
Create Date: 2026-12-16 11:10:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "009"
down_revision: str | Sequence[str] | None = "008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_HNSW_VECTOR_DIMS: tuple[int, ...] = (768, 1024, 1536)
_EMBEDDING_COMMENT = "原生 pgvector 向量列（SQLite 退化为 TEXT）；无可用向量模型时为空"


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"

    if is_pg:
        op.execute("CREATE EXTENSION IF NOT EXISTS vector")
        op.execute("ALTER TABLE yp_memory_projection ADD COLUMN IF NOT EXISTS embedding vector")
        op.execute(f"COMMENT ON COLUMN yp_memory_projection.embedding IS '{_EMBEDDING_COMMENT}'")
        op.execute(
            "UPDATE yp_memory_projection "
            "SET embedding = (embedding_json::text)::vector "
            "WHERE embedding_json IS NOT NULL AND embedding IS NULL"
        )
        for dim in _HNSW_VECTOR_DIMS:
            op.execute(
                f"CREATE INDEX IF NOT EXISTS ix_yp_memory_projection_hnsw_{dim} "
                f"ON yp_memory_projection "
                f"USING hnsw ((embedding::vector({dim})) vector_cosine_ops) "
                f"WHERE vector_dims(embedding) = {dim}"
            )
        op.execute(
            """
            DO $$
            BEGIN
                IF to_regtype('halfvec') IS NOT NULL THEN
                    EXECUTE 'CREATE INDEX IF NOT EXISTS ix_yp_memory_projection_hnsw_3072 '
                        || 'ON yp_memory_projection '
                        || 'USING hnsw ((embedding::halfvec(3072)) halfvec_cosine_ops) '
                        || 'WHERE vector_dims(embedding) = 3072';
                END IF;
            END $$;
            """
        )
    else:
        op.add_column(
            "yp_memory_projection",
            sa.Column("embedding", sa.Text(), nullable=True, comment=_EMBEDDING_COMMENT),
        )
        op.execute(
            "UPDATE yp_memory_projection "
            "SET embedding = embedding_json "
            "WHERE embedding_json IS NOT NULL AND embedding IS NULL"
        )


def downgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"

    if is_pg:
        op.execute("DROP INDEX IF EXISTS ix_yp_memory_projection_hnsw_3072")
        for dim in reversed(_HNSW_VECTOR_DIMS):
            op.execute(f"DROP INDEX IF EXISTS ix_yp_memory_projection_hnsw_{dim}")
        op.execute("ALTER TABLE yp_memory_projection DROP COLUMN IF EXISTS embedding")
    else:
        op.drop_column("yp_memory_projection", "embedding")
