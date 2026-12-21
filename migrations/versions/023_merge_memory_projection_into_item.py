# -*- coding: utf-8 -*-
"""合并 yp_memory_projection 至 yp_memory_item 并移除重复向量存储列 embedding_json。

Revision ID: 023
Revises: 022
Create Date: 2026-12-21 08:40:00
"""

from collections.abc import Sequence
from typing import Any

from alembic import op
import sqlalchemy as sa
from sqlalchemy.exc import SQLAlchemyError

from app.models.base import ShanghaiDateTime
from app.models.memory import PgVectorType
from migrations.helpers import enable_pg_bypass_rls

revision: str = "023"
down_revision: str | Sequence[str] | None = "022"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ITEM_TABLE = "yp_memory_item"
_PROJ_TABLE = "yp_memory_projection"
_HNSW_VECTOR_DIMS: tuple[int, ...] = (768, 1024, 1536)

_SEARCH_TEXT_COMMENT = "词法检索文本（与条目写入同事务同步维护，遗忘时清空）"
_EMBEDDING_COMMENT = "原生 pgvector 向量列（SQLite 退化为 TEXT，唯一向量存储）；无可用向量模型时为空"
_EMBEDDING_KEY_COMMENT = "向量模型与维数标识"
_EMBEDDING_DIM_COMMENT = "向量维数"
_EMBEDDING_REV_COMMENT = "当前向量对应的条目修订号（异步回填与版本防陈旧校验）"

_NON_VECTOR_NEW_COLUMNS: tuple[tuple[str, sa.types.TypeEngine[Any], bool, str | None, str], ...] = (
    ("search_text", sa.Text(), False, "", _SEARCH_TEXT_COMMENT),
    ("embedding_key", sa.String(length=64), True, None, _EMBEDDING_KEY_COMMENT),
    ("embedding_dim", sa.Integer(), True, None, _EMBEDDING_DIM_COMMENT),
    ("embedding_revision", sa.Integer(), True, None, _EMBEDDING_REV_COMMENT),
)

_ALL_MERGED_COLUMN_NAMES: tuple[str, ...] = (
    "search_text",
    "embedding",
    "embedding_key",
    "embedding_dim",
    "embedding_revision",
)


def _has_table(bind: sa.Connection, table_name: str) -> bool:
    return table_name in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    if not _has_table(bind, table_name):
        return False
    return any(col["name"] == column_name for col in sa.inspect(bind).get_columns(table_name))


def _ensure_pg_extension(bind: sa.Connection, ext_name: str) -> bool:
    try:
        with bind.begin_nested():
            bind.execute(sa.text(f"CREATE EXTENSION IF NOT EXISTS {ext_name}"))
    except SQLAlchemyError:
        pass
    return bool(
        bind.execute(
            sa.text("SELECT 1 FROM pg_extension WHERE extname = :name"),
            {"name": ext_name},
        ).scalar()
    )


def _build_search_text(subject: str | None, content: str | None, applies_when: str | None) -> str:
    return "\n".join(part.strip() for part in (subject, content, applies_when) if part and part.strip())


def _backfill_from_projection_pg(bind: sa.Connection) -> None:
    has_emb = _has_column(bind, _PROJ_TABLE, "embedding")
    has_emb_json = _has_column(bind, _PROJ_TABLE, "embedding_json")
    has_vector_col = _has_column(bind, _ITEM_TABLE, "embedding")
    if has_emb and has_emb_json:
        emb_expr = "COALESCE(p.embedding, (p.embedding_json::text)::vector)"
    elif has_emb:
        emb_expr = "p.embedding"
    elif has_emb_json:
        emb_expr = "(p.embedding_json::text)::vector"
    else:
        emb_expr = "NULL::vector"

    if has_vector_col:
        bind.execute(
            sa.text(
                f"""
                WITH ranked AS (
                    SELECT DISTINCT ON (p.tenant_id, p.item_id)
                        p.tenant_id,
                        p.item_id,
                        p.revision,
                        p.search_text,
                        {emb_expr} AS emb,
                        p.embedding_key,
                        p.embedding_dim
                    FROM {_PROJ_TABLE} p
                    WHERE COALESCE(p.is_deleted, 0) = 0
                    ORDER BY p.tenant_id, p.item_id, p.revision DESC, p.id DESC
                )
                UPDATE {_ITEM_TABLE} i
                SET search_text = CASE WHEN i.state = 'active' THEN COALESCE(r.search_text, '') ELSE '' END,
                    embedding = CASE WHEN i.state = 'active' THEN r.emb ELSE NULL END,
                    embedding_key = CASE WHEN i.state = 'active' AND r.emb IS NOT NULL THEN r.embedding_key ELSE NULL END,
                    embedding_dim = CASE WHEN i.state = 'active' AND r.emb IS NOT NULL THEN r.embedding_dim ELSE NULL END,
                    embedding_revision = CASE WHEN i.state = 'active' AND r.emb IS NOT NULL THEN r.revision ELSE NULL END
                FROM ranked r
                WHERE i.tenant_id = r.tenant_id AND i.id = r.item_id
                """
            )
        )
    else:
        bind.execute(
            sa.text(
                f"""
                WITH ranked AS (
                    SELECT DISTINCT ON (p.tenant_id, p.item_id)
                        p.tenant_id,
                        p.item_id,
                        p.search_text
                    FROM {_PROJ_TABLE} p
                    WHERE COALESCE(p.is_deleted, 0) = 0
                    ORDER BY p.tenant_id, p.item_id, p.revision DESC, p.id DESC
                )
                UPDATE {_ITEM_TABLE} i
                SET search_text = CASE WHEN i.state = 'active' THEN COALESCE(r.search_text, '') ELSE '' END
                FROM ranked r
                WHERE i.tenant_id = r.tenant_id AND i.id = r.item_id
                """
            )
        )


def _backfill_from_projection_sqlite(bind: sa.Connection) -> None:
    has_emb = _has_column(bind, _PROJ_TABLE, "embedding")
    has_emb_json = _has_column(bind, _PROJ_TABLE, "embedding_json")
    if has_emb and has_emb_json:
        emb_select = "COALESCE(embedding, embedding_json)"
    elif has_emb:
        emb_select = "embedding"
    elif has_emb_json:
        emb_select = "embedding_json"
    else:
        emb_select = "NULL"

    rows = bind.execute(
        sa.text(
            f"SELECT tenant_id, item_id, revision, search_text, {emb_select}, embedding_key, embedding_dim "
            f"FROM {_PROJ_TABLE} "
            "WHERE COALESCE(is_deleted, 0) = 0 "
            "ORDER BY tenant_id, item_id, revision DESC, id DESC"
        )
    ).all()
    seen: set[tuple[int, int]] = set()
    update_stmt = sa.text(
        f"UPDATE {_ITEM_TABLE} SET "
        "search_text = CASE WHEN state = 'active' THEN :search_text ELSE '' END, "
        "embedding = CASE WHEN state = 'active' THEN :embedding ELSE NULL END, "
        "embedding_key = CASE WHEN state = 'active' AND :has_emb = 1 THEN :embedding_key ELSE NULL END, "
        "embedding_dim = CASE WHEN state = 'active' AND :has_emb = 1 THEN :embedding_dim ELSE NULL END, "
        "embedding_revision = CASE WHEN state = 'active' AND :has_emb = 1 THEN :embedding_revision ELSE NULL END "
        "WHERE tenant_id = :tenant_id AND id = :item_id"
    )
    for tenant_id, item_id, revision, search_text, embedding, embedding_key, embedding_dim in rows:
        key = (int(tenant_id), int(item_id))
        if key in seen:
            continue
        seen.add(key)
        has_val = embedding is not None
        bind.execute(
            update_stmt,
            {
                "tenant_id": key[0],
                "item_id": key[1],
                "search_text": search_text or "",
                "embedding": embedding,
                "has_emb": 1 if has_val else 0,
                "embedding_key": embedding_key if has_val else None,
                "embedding_dim": embedding_dim if has_val else None,
                "embedding_revision": int(revision) if has_val else None,
            },
        )


def _backfill_missing_search_text(bind: sa.Connection) -> None:
    rows = bind.execute(
        sa.text(
            f"SELECT id, subject, content, applies_when FROM {_ITEM_TABLE} "
            "WHERE state = 'active' AND COALESCE(is_deleted, 0) = 0 AND (search_text IS NULL OR search_text = '')"
        )
    ).all()
    if not rows:
        return
    update_stmt = sa.text(f"UPDATE {_ITEM_TABLE} SET search_text = :search_text WHERE id = :id")
    for item_id, subject, content, applies_when in rows:
        computed = _build_search_text(subject, content, applies_when)
        if computed:
            bind.execute(update_stmt, {"id": int(item_id), "search_text": computed})


def _drop_pg_item_indexes() -> None:
    op.execute(f"DROP INDEX IF EXISTS ix_{_ITEM_TABLE}_hnsw_3072")
    for dim in reversed(_HNSW_VECTOR_DIMS):
        op.execute(f"DROP INDEX IF EXISTS ix_{_ITEM_TABLE}_hnsw_{dim}")
    op.execute(f"DROP INDEX IF EXISTS ix_{_ITEM_TABLE}_trgm")


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    if not _has_table(bind, _ITEM_TABLE):
        return

    has_trgm = False
    has_vector = False
    if is_pg:
        has_trgm = _ensure_pg_extension(bind, "pg_trgm")
        has_vector = _ensure_pg_extension(bind, "vector")

        if not _has_column(bind, _ITEM_TABLE, "search_text"):
            op.execute(f"ALTER TABLE {_ITEM_TABLE} ADD COLUMN IF NOT EXISTS search_text TEXT NOT NULL DEFAULT ''")
            op.execute(f"COMMENT ON COLUMN {_ITEM_TABLE}.search_text IS '{_SEARCH_TEXT_COMMENT}'")
        if has_vector and not _has_column(bind, _ITEM_TABLE, "embedding"):
            op.execute(f"ALTER TABLE {_ITEM_TABLE} ADD COLUMN IF NOT EXISTS embedding vector")
            op.execute(f"COMMENT ON COLUMN {_ITEM_TABLE}.embedding IS '{_EMBEDDING_COMMENT}'")
        for name, col_type, _nullable, _default, comment in _NON_VECTOR_NEW_COLUMNS[1:]:
            if not _has_column(bind, _ITEM_TABLE, name):
                sql_type = "VARCHAR(64)" if isinstance(col_type, sa.String) else "INTEGER"
                op.execute(f"ALTER TABLE {_ITEM_TABLE} ADD COLUMN IF NOT EXISTS {name} {sql_type}")
                op.execute(f"COMMENT ON COLUMN {_ITEM_TABLE}.{name} IS '{comment}'")
    else:
        missing_specs = [spec for spec in _NON_VECTOR_NEW_COLUMNS if not _has_column(bind, _ITEM_TABLE, spec[0])]
        missing_embedding = not _has_column(bind, _ITEM_TABLE, "embedding")
        if missing_specs or missing_embedding:
            with op.batch_alter_table(_ITEM_TABLE) as batch_op:
                for name, col_type, nullable, server_default, comment in missing_specs:
                    if name == "search_text":
                        batch_op.add_column(
                            sa.Column(
                                name,
                                col_type,
                                nullable=nullable,
                                server_default=server_default,
                                comment=comment,
                            )
                        )
                if missing_embedding:
                    batch_op.add_column(sa.Column("embedding", sa.Text(), nullable=True, comment=_EMBEDDING_COMMENT))
                for name, col_type, nullable, server_default, comment in missing_specs:
                    if name != "search_text":
                        batch_op.add_column(
                            sa.Column(
                                name,
                                col_type,
                                nullable=nullable,
                                server_default=server_default,
                                comment=comment,
                            )
                        )

    if _has_table(bind, _PROJ_TABLE):
        if is_pg:
            _backfill_from_projection_pg(bind)
        else:
            _backfill_from_projection_sqlite(bind)

        if is_pg:
            op.execute(f"DROP INDEX IF EXISTS ix_{_PROJ_TABLE}_hnsw_3072")
            for dim in reversed(_HNSW_VECTOR_DIMS):
                op.execute(f"DROP INDEX IF EXISTS ix_{_PROJ_TABLE}_hnsw_{dim}")
            op.execute(f"DROP INDEX IF EXISTS ix_{_PROJ_TABLE}_trgm")
            op.execute(f"DROP POLICY IF EXISTS {_PROJ_TABLE}_tenant_isolation ON {_PROJ_TABLE}")
            op.execute(f"ALTER TABLE {_PROJ_TABLE} NO FORCE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {_PROJ_TABLE} DISABLE ROW LEVEL SECURITY")
            op.execute(f"DROP TABLE IF EXISTS {_PROJ_TABLE}")
        else:
            op.drop_table(_PROJ_TABLE)

    _backfill_missing_search_text(bind)

    if is_pg:
        op.execute(
            f"COMMENT ON TABLE {_ITEM_TABLE} IS "
            "'记忆条目表（生效条目原位递增版本，内置强一致词法检索文本与唯一向量列，待审建议为独立行）'"
        )
        if _has_column(bind, "yp_agent_run", "handoff_from_run_id"):
            op.execute(
                "COMMENT ON COLUMN yp_agent_run.handoff_from_run_id IS "
                "'触发本轮受控转交的来源运行 ID；空值表示非转交运行'"
            )
        if has_trgm:
            op.execute(f"CREATE INDEX IF NOT EXISTS ix_{_ITEM_TABLE}_trgm ON {_ITEM_TABLE} USING gin (search_text gin_trgm_ops)")
        if has_vector and _has_column(bind, _ITEM_TABLE, "embedding"):
            for dim in _HNSW_VECTOR_DIMS:
                op.execute(
                    f"CREATE INDEX IF NOT EXISTS ix_{_ITEM_TABLE}_hnsw_{dim} "
                    f"ON {_ITEM_TABLE} "
                    f"USING hnsw ((embedding::vector({dim})) vector_cosine_ops) "
                    f"WHERE state = 'active' AND is_deleted = 0 AND vector_dims(embedding) = {dim}"
                )
            op.execute(
                f"""
                DO $$
                BEGIN
                    IF to_regtype('halfvec') IS NOT NULL THEN
                        EXECUTE 'CREATE INDEX IF NOT EXISTS ix_{_ITEM_TABLE}_hnsw_3072 '
                            || 'ON {_ITEM_TABLE} '
                            || 'USING hnsw ((embedding::halfvec(3072)) halfvec_cosine_ops) '
                            || 'WHERE state = ''active'' AND is_deleted = 0 AND vector_dims(embedding) = 3072';
                    END IF;
                END $$;
                """
            )


def downgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    if not _has_table(bind, _PROJ_TABLE):
        op.create_table(
            _PROJ_TABLE,
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
            sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
            sa.Column("scope_id", sa.Integer(), nullable=False, comment="所属记忆范围 ID"),
            sa.Column("item_id", sa.Integer(), nullable=False, comment="关联记忆条目 ID"),
            sa.Column("revision", sa.Integer(), nullable=False, comment="投影对应的条目修订号"),
            sa.Column("index_generation", sa.String(length=64), nullable=False, comment="索引代号（向量模型、维数或切分规则变化时更换）"),
            sa.Column("search_text", sa.Text(), nullable=False, comment="词法检索文本"),
            sa.Column("embedding", PgVectorType() if is_pg else sa.Text(), nullable=True, comment=_EMBEDDING_COMMENT),
            sa.Column("embedding_json", sa.Text(), nullable=True, comment="向量 JSON 数组文本；无可用向量模型时为空"),
            sa.Column("embedding_key", sa.String(length=64), nullable=True, comment=_EMBEDDING_KEY_COMMENT),
            sa.Column("embedding_dim", sa.Integer(), nullable=True, comment=_EMBEDDING_DIM_COMMENT),
            sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
            sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
            sa.PrimaryKeyConstraint("id"),
            comment="记忆检索派生投影表（可删除重建，按索引代号隔离）",
        )
        op.create_index(op.f(f"ix_{_PROJ_TABLE}_tenant_id"), _PROJ_TABLE, ["tenant_id"], unique=False)
        op.create_index(f"uq_{_PROJ_TABLE}_item_gen", _PROJ_TABLE, ["tenant_id", "item_id", "index_generation"], unique=True)
        op.create_index(f"ix_{_PROJ_TABLE}_scope", _PROJ_TABLE, ["tenant_id", "index_generation", "scope_id"], unique=False)
        if is_pg:
            if _ensure_pg_extension(bind, "pg_trgm"):
                op.execute(f"CREATE INDEX IF NOT EXISTS ix_{_PROJ_TABLE}_trgm ON {_PROJ_TABLE} USING gin (search_text gin_trgm_ops)")
            if _ensure_pg_extension(bind, "vector"):
                for dim in _HNSW_VECTOR_DIMS:
                    op.execute(
                        f"CREATE INDEX IF NOT EXISTS ix_{_PROJ_TABLE}_hnsw_{dim} "
                        f"ON {_PROJ_TABLE} "
                        f"USING hnsw ((embedding::vector({dim})) vector_cosine_ops) "
                        f"WHERE vector_dims(embedding) = {dim}"
                    )
                op.execute(
                    f"""
                    DO $$
                    BEGIN
                        IF to_regtype('halfvec') IS NOT NULL THEN
                            EXECUTE 'CREATE INDEX IF NOT EXISTS ix_{_PROJ_TABLE}_hnsw_3072 '
                                || 'ON {_PROJ_TABLE} '
                                || 'USING hnsw ((embedding::halfvec(3072)) halfvec_cosine_ops) '
                                || 'WHERE vector_dims(embedding) = 3072';
                        END IF;
                    END $$;
                    """
                )
            op.execute(f"ALTER TABLE {_PROJ_TABLE} ENABLE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {_PROJ_TABLE} FORCE ROW LEVEL SECURITY")
            op.execute(
                f"""CREATE POLICY {_PROJ_TABLE}_tenant_isolation ON {_PROJ_TABLE}
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )
                WITH CHECK (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )

    if _has_table(bind, _ITEM_TABLE) and _has_column(bind, _ITEM_TABLE, "search_text"):
        has_emb = _has_column(bind, _ITEM_TABLE, "embedding")
        if is_pg:
            emb_col = "embedding" if has_emb else "NULL::vector"
            emb_json_col = "CASE WHEN embedding IS NULL THEN NULL ELSE embedding::text END" if has_emb else "NULL::text"
            bind.execute(
                sa.text(
                    f"""
                    INSERT INTO {_PROJ_TABLE} (
                        tenant_id, scope_id, item_id, revision, index_generation,
                        search_text, embedding, embedding_json, embedding_key, embedding_dim,
                        create_time, update_time, is_deleted, status
                    )
                    SELECT
                        tenant_id, scope_id, id, revision, 'g1',
                        search_text, {emb_col}, {emb_json_col}, embedding_key, embedding_dim,
                        create_time, update_time, 0, 1
                    FROM {_ITEM_TABLE}
                    WHERE state = 'active' AND COALESCE(is_deleted, 0) = 0
                    ON CONFLICT (tenant_id, item_id, index_generation) DO NOTHING
                    """
                )
            )
        else:
            emb_col = "embedding" if has_emb else "NULL"
            bind.execute(
                sa.text(
                    f"""
                    INSERT OR IGNORE INTO {_PROJ_TABLE} (
                        tenant_id, scope_id, item_id, revision, index_generation,
                        search_text, embedding, embedding_json, embedding_key, embedding_dim,
                        create_time, update_time, is_deleted, status
                    )
                    SELECT
                        tenant_id, scope_id, id, revision, 'g1',
                        search_text, {emb_col}, {emb_col}, embedding_key, embedding_dim,
                        create_time, update_time, 0, 1
                    FROM {_ITEM_TABLE}
                    WHERE state = 'active' AND COALESCE(is_deleted, 0) = 0
                    """
                )
            )

    if is_pg:
        _drop_pg_item_indexes()
        if _has_table(bind, _ITEM_TABLE):
            op.execute(
                f"COMMENT ON TABLE {_ITEM_TABLE} IS "
                "'记忆条目表（生效条目原位递增版本，待审建议为带目标与预期版本的独立行）'"
            )

    present_cols = [name for name in _ALL_MERGED_COLUMN_NAMES if _has_column(bind, _ITEM_TABLE, name)]
    if present_cols:
        if is_pg:
            for name in reversed(present_cols):
                op.execute(f"ALTER TABLE {_ITEM_TABLE} DROP COLUMN IF EXISTS {name}")
        else:
            with op.batch_alter_table(_ITEM_TABLE) as batch_op:
                for name in reversed(present_cols):
                    batch_op.drop_column(name)
