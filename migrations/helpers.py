# -*- coding: utf-8 -*-
"""Alembic 迁移共享辅助：PostgreSQL 原生扩展索引目录校验。"""

from __future__ import annotations

from dataclasses import dataclass
import re

import sqlalchemy as sa

_WS_RE = re.compile(r"\s+")


@dataclass(frozen=True, slots=True)
class PgNativeIndexSpec:
    """PostgreSQL 扩展原生 SQL 索引的完整目录签名（缺一不可，杜绝同名异构索引漏检）。"""

    table_name: str
    index_name: str
    access_method: str
    key_expr: str
    opclass_name: str
    predicate: str | None = None
    optional_pg_type: str | None = None


PG_EXTENSION_INDEX_SPECS: tuple[PgNativeIndexSpec, ...] = (
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_trgm",
        access_method="gin",
        key_expr="search_text",
        opclass_name="gin_trgm_ops",
        predicate=None,
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_768",
        access_method="hnsw",
        key_expr="(embedding::vector(768))",
        opclass_name="vector_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 768))",
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_1024",
        access_method="hnsw",
        key_expr="(embedding::vector(1024))",
        opclass_name="vector_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 1024))",
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_1536",
        access_method="hnsw",
        key_expr="(embedding::vector(1536))",
        opclass_name="vector_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 1536))",
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_3072",
        access_method="hnsw",
        key_expr="(embedding::halfvec(3072))",
        opclass_name="halfvec_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 3072))",
        optional_pg_type="halfvec",
    ),
)

_PG_EXTENSION_SPEC_BY_KEY: dict[tuple[str, str], PgNativeIndexSpec] = {(spec.table_name, spec.index_name): spec for spec in PG_EXTENSION_INDEX_SPECS}


def _norm_pg_expr(expr: str | None) -> str | None:
    if expr is None:
        return None
    return _WS_RE.sub(" ", expr.strip()).lower()


def enable_pg_bypass_rls(bind: sa.Connection) -> None:
    """在 PostgreSQL 当前迁移事务内启用事务级 app.bypass_rls='on'。"""
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))


def verified_pg_extension_indexes(bind: sa.Connection) -> frozenset[tuple[str, str]]:
    """仅在 PostgreSQL 上核对系统目录，返回同时满足访问方法、表达式、操作符类、谓词与有效性的原生扩展索引集合。"""
    if bind.dialect.name != "postgresql":
        return frozenset()

    index_names = [spec.index_name for spec in PG_EXTENSION_INDEX_SPECS]
    rows = (
        bind.execute(
            sa.text(
                "SELECT "
                "  t.relname AS table_name, "
                "  i.relname AS index_name, "
                "  am.amname AS access_method, "
                "  idx.indisvalid AS is_valid, "
                "  idx.indisunique AS is_unique, "
                "  idx.indnatts AS key_count, "
                "  pg_get_indexdef(idx.indexrelid, 1, true) AS key_expr, "
                "  opc.opcname AS opclass_name, "
                "  pg_get_expr(idx.indpred, idx.indrelid) AS predicate "
                "FROM pg_index idx "
                "JOIN pg_class i ON i.oid = idx.indexrelid "
                "JOIN pg_class t ON t.oid = idx.indrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace "
                "JOIN pg_am am ON am.oid = i.relam "
                "LEFT JOIN pg_opclass opc ON opc.oid = idx.indclass[0] "
                "WHERE n.nspname = current_schema() "
                "  AND t.relname = 'loom_memory_item' "
                "  AND i.relname = ANY(:names)"
            ),
            {"names": index_names},
        )
        .mappings()
        .all()
    )

    verified: set[tuple[str, str]] = set()
    for row in rows:
        key = (str(row["table_name"]), str(row["index_name"]))
        spec = _PG_EXTENSION_SPEC_BY_KEY.get(key)
        if spec is None:
            continue
        if (
            row["is_valid"] is True
            and row["is_unique"] is False
            and int(row["key_count"]) == 1
            and str(row["access_method"]) == spec.access_method
            and _norm_pg_expr(row["key_expr"]) == _norm_pg_expr(spec.key_expr)
            and str(row["opclass_name"] or "") == spec.opclass_name
            and _norm_pg_expr(row["predicate"]) == _norm_pg_expr(spec.predicate)
        ):
            verified.add(key)
    return frozenset(verified)


def expected_pg_extension_indexes(bind: sa.Connection) -> frozenset[tuple[str, str]]:
    """返回当前 PostgreSQL 实例应存在的全部原生扩展索引集合（按表存在性与 halfvec 可用性判定）。"""
    if bind.dialect.name != "postgresql":
        return frozenset()
    has_table = bind.execute(sa.text("SELECT to_regclass('loom_memory_item') IS NOT NULL")).scalar_one()
    if not has_table:
        return frozenset()
    expected: set[tuple[str, str]] = set()
    for spec in PG_EXTENSION_INDEX_SPECS:
        if spec.optional_pg_type is not None:
            has_type = bind.execute(sa.text("SELECT to_regtype(:tname) IS NOT NULL"), {"tname": spec.optional_pg_type}).scalar_one()
            if not has_type:
                continue
        expected.add((spec.table_name, spec.index_name))
    return frozenset(expected)


def missing_pg_extension_indexes(bind: sa.Connection) -> list[PgNativeIndexSpec]:
    """返回当前 PostgreSQL 实例缺失或目录签名不合法的原生扩展索引定义列表（供 alembic check 拦截）。"""
    missing_keys = sorted(expected_pg_extension_indexes(bind) - verified_pg_extension_indexes(bind))
    return [_PG_EXTENSION_SPEC_BY_KEY[key] for key in missing_keys]
