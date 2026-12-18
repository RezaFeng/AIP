# -*- coding: utf-8 -*-
"""同库记忆检索插件：PostgreSQL 真 SQL CTE 双路 RRF（pg_trgm GIN + pgvector HNSW）与 SQLite 纯词法实现。

两种实现都只在 ``(tenant_id, index_generation, scope_id IN :scope_ids)`` 授权范围内由数据库完成
评分与排序，仅向 Python 返回 Top-K 引用元组，不把范围内文本整体拉入进程内存。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import json
import re

from sqlalchemy import bindparam, delete, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryProjection
from app.services.memory.protocols import (
    MemoryProjectionRecord,
    ProjectionDeleteSpec,
    ScopedSearchQuery,
    ScoredMemoryCandidate,
)

RRF_K = 60
"""Reciprocal Rank Fusion 常数：fused = Σ 1 / (RRF_K + rank)。"""

TERM_WEIGHT = 0.6
"""查询词元（中文二元组 / 拉丁词）命中率在词法分中的权重。"""

TRIGRAM_WEIGHT = 0.3
"""pg_trgm word_similarity 在词法分中的权重。"""

EXACT_WEIGHT = 0.1
"""完整查询大小写无关子串命中在词法分中的权重。"""

TRIGRAM_THRESHOLD = 0.3
"""pg_trgm 单独入围词法候选所需的最低 word_similarity（与 pg_trgm 默认阈值一致）。"""

HNSW_VECTOR_DIMS: frozenset[int] = frozenset({768, 1024, 1536})
"""已建立部分表达式 HNSW 索引的常见 pgvector 向量维度。"""

HNSW_HALFVEC_DIM = 3072
"""PG 存在 halfvec 类型时建立部分表达式 HNSW 索引的 3072 维。"""

_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]+")
_WORD_RE = re.compile(r"[0-9a-z]+")


def lexical_terms(query: str, *, max_terms: int) -> tuple[str, ...]:
    """把查询拆成小写词元：连续中文取二元组（单字查询保留单字），拉丁与数字取整词。"""
    normalized = (query or "").strip().lower()
    terms: list[str] = []
    for run in _CJK_RE.findall(normalized):
        if len(run) == 1:
            terms.append(run)
        else:
            terms.extend(run[i : i + 2] for i in range(len(run) - 1))
    terms.extend(word for word in _WORD_RE.findall(normalized) if len(word) >= 2)
    return tuple(dict.fromkeys(terms))[: max(1, max_terms)]


def build_search_text(*parts: str | None) -> str:
    """拼接可检索文本。"""
    return "\n".join(part.strip() for part in parts if part and part.strip())


def encode_embedding(vector: Sequence[float] | None) -> str | None:
    """把向量编码为 pgvector 可直接解析的紧凑 JSON 数组文本。"""
    if vector is None:
        return None
    return json.dumps([float(v) for v in vector], separators=(",", ":"))


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def build_ilike_patterns(query_text: str, terms: Sequence[str]) -> list[str]:
    """构造供 PG GIN trgm 索引裁剪的 ILIKE 模式列表。"""
    patterns: list[str] = []
    for term in terms:
        if term:
            patterns.append(f"%{_escape_like(term)}%")
    stripped = query_text.strip()
    if stripped:
        exact_pat = f"%{_escape_like(stripped)}%"
        if exact_pat not in patterns:
            patterns.append(exact_pat)
    return patterns


@dataclass(frozen=True, slots=True)
class MemoryIndexDeps:
    """检索插件运行依赖。"""

    sessions: async_sessionmaker[AsyncSession]
    max_query_terms: int = 64


class _SameDatabaseProjectionStore:
    """同库投影表的批量幂等写入与规格化删除（旧修订号不能覆盖新投影）。"""

    uses_projection_table: bool = True

    def __init__(self, deps: MemoryIndexDeps) -> None:
        self._deps = deps

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
        return build_search_text(subject, content, applies_when)

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None:
        if not records:
            return
        by_tenant: dict[int, dict[tuple[int, str], MemoryProjectionRecord]] = {}
        for record in records:
            bucket = by_tenant.setdefault(record.tenant_id, {})
            key = (record.item_id, record.index_generation)
            prev = bucket.get(key)
            if prev is None or prev.revision <= record.revision:
                bucket[key] = record
        for tenant_id, deduped in by_tenant.items():
            items = list(deduped.values())
            if not items:
                continue
            with tenant_scope(tenant_id):
                async with self._deps.sessions.begin() as db:
                    insert_fn = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
                    now = shanghai_now(naive=True)
                    rows = []
                    for record in items:
                        encoded = encode_embedding(record.embedding)
                        rows.append(
                            {
                                "tenant_id": record.tenant_id,
                                "scope_id": record.scope_id,
                                "item_id": record.item_id,
                                "revision": record.revision,
                                "index_generation": record.index_generation,
                                "search_text": record.search_text,
                                "embedding": encoded,
                                "embedding_json": encoded,
                                "embedding_key": record.embedding_key if record.embedding is not None else None,
                                "embedding_dim": len(record.embedding) if record.embedding is not None else None,
                                "create_time": now,
                                "update_time": now,
                                "is_deleted": 0,
                                "status": 1,
                            }
                        )
                    stmt = insert_fn(MemoryProjection).values(rows)
                    excluded = stmt.excluded
                    stmt = stmt.on_conflict_do_update(
                        index_elements=["tenant_id", "item_id", "index_generation"],
                        set_={
                            "scope_id": excluded.scope_id,
                            "revision": excluded.revision,
                            "search_text": excluded.search_text,
                            "embedding": excluded.embedding,
                            "embedding_json": excluded.embedding_json,
                            "embedding_key": excluded.embedding_key,
                            "embedding_dim": excluded.embedding_dim,
                            "update_time": excluded.update_time,
                        },
                        where=MemoryProjection.__table__.c.revision <= excluded.revision,
                    )
                    await db.execute(stmt)

    async def delete_projections(self, spec: ProjectionDeleteSpec) -> None:
        ids = sorted({int(i) for i in spec.item_ids})
        if not ids and spec.scope_id is None:
            return
        with tenant_scope(spec.tenant_id):
            async with self._deps.sessions.begin() as db:
                stmt = delete(MemoryProjection).where(MemoryProjection.tenant_id == spec.tenant_id)
                if spec.scope_id is not None:
                    stmt = stmt.where(MemoryProjection.scope_id == spec.scope_id)
                if ids:
                    stmt = stmt.where(MemoryProjection.item_id.in_(ids))
                if spec.index_generation is not None:
                    stmt = stmt.where(MemoryProjection.index_generation == spec.index_generation)
                await db.execute(stmt.execution_options(synchronize_session=False))


def _candidates(rows: Sequence[object]) -> list[ScoredMemoryCandidate]:
    return [
        ScoredMemoryCandidate(
            scope_id=int(row.scope_id),
            item_id=int(row.item_id),
            revision=int(row.revision),
            lexical_score=float(row.lexical_score or 0.0),
            semantic_score=float(row.semantic_score or 0.0),
            fused_score=float(row.fused_score or 0.0),
        )
        for row in rows
    ]


def build_pg_hybrid_search_sql(
    query: ScopedSearchQuery,
    *,
    has_trgm: bool,
    has_vector: bool,
    has_halfvec: bool,
    max_query_terms: int = 64,
) -> tuple[str, dict[str, object]]:
    """构建 PostgreSQL 真索引化双路 RRF SQL 与参数（供执行器与单测直接核验）。

    - 词法路直接基于 ``yp_memory_projection`` 触发 ``ix_yp_memory_projection_trgm`` GIN 索引裁剪候选集；
    - 语义路直接基于原生 ``embedding`` 列与部分表达式 HNSW 索引（768/1024/1536 走 ``vector(d)``，3072 走 ``halfvec(3072)``），
      彻底消灭读路径逐行 JSON 解析。
    """
    use_vector = has_vector and query.query_embedding is not None and query.embedding_key is not None
    terms = list(lexical_terms(query.text, max_terms=max_query_terms))
    has_lexical = bool(query.text.strip())
    candidate_limit = max(int(query.limit) * 4, 32)
    params: dict[str, object] = {
        "tenant_id": query.tenant_id,
        "generation": query.index_generation,
        "scope_ids": list(query.scope_ids),
        "rrf_k": RRF_K,
        "limit": int(query.limit),
        "candidate_limit": candidate_limit,
    }

    if has_lexical:
        ilike_patterns = build_ilike_patterns(query.text, terms)
        trigram_expr = "word_similarity(:q, s.search_text)" if has_trgm else "0.0"
        if has_trgm and ilike_patterns:
            gin_filter = "AND (:q <% s.search_text OR s.search_text ILIKE ANY(CAST(:ilike_patterns AS text[])))"
        elif has_trgm:
            gin_filter = "AND (:q <% s.search_text)"
        elif ilike_patterns:
            gin_filter = "AND s.search_text ILIKE ANY(CAST(:ilike_patterns AS text[]))"
        else:
            gin_filter = "AND strpos(lower(s.search_text), lower(:q)) > 0"
        lexical_sql = f"""
            lex_candidates AS (
                SELECT s.scope_id, s.item_id, s.revision, s.search_text
                FROM yp_memory_projection s
                WHERE s.tenant_id = :tenant_id
                  AND s.index_generation = :generation
                  AND s.scope_id IN :scope_ids
                  AND s.is_deleted = 0
                  {gin_filter}
            ),
            lex AS (
                SELECT s.scope_id, s.item_id, s.revision,
                       (th.term_hits / GREATEST(:n_terms, 1)) * {TERM_WEIGHT}
                       + {trigram_expr} * {TRIGRAM_WEIGHT}
                       + CASE WHEN strpos(lower(s.search_text), lower(:q)) > 0 THEN {EXACT_WEIGHT} ELSE 0.0 END AS lexical_score,
                       th.term_hits AS term_hits,
                       {trigram_expr} AS trigram_score,
                       strpos(lower(s.search_text), lower(:q)) > 0 AS exact_hit
                FROM lex_candidates s
                CROSS JOIN LATERAL (
                    SELECT count(*)::float8 AS term_hits
                    FROM unnest(CAST(:terms AS text[])) AS t(term)
                    WHERE strpos(lower(s.search_text), t.term) > 0
                ) th
            ),
            lex_ranked AS (
                SELECT scope_id, item_id, revision, lexical_score,
                       ROW_NUMBER() OVER (ORDER BY lexical_score DESC, item_id ASC) AS rnk
                FROM (
                    SELECT scope_id, item_id, revision, lexical_score
                    FROM lex
                    WHERE term_hits > 0 OR exact_hit OR trigram_score >= :trgm_threshold
                    ORDER BY lexical_score DESC, item_id ASC
                    LIMIT :candidate_limit
                ) lex_top
            )"""
        params.update(
            {
                "q": query.text.strip(),
                "terms": terms,
                "n_terms": len(terms),
                "trgm_threshold": TRIGRAM_THRESHOLD,
            }
        )
        if ilike_patterns:
            params["ilike_patterns"] = ilike_patterns
    else:
        lexical_sql = """
            lex_ranked AS (
                SELECT 0::bigint AS scope_id, 0::bigint AS item_id, 0::int AS revision, 0.0::float8 AS lexical_score, 0::bigint AS rnk
                WHERE false
            )"""

    if use_vector and query.query_embedding is not None:
        qdim = len(query.query_embedding)
        if qdim in HNSW_VECTOR_DIMS:
            dist_expr = f"(s.embedding::vector({qdim})) <=> CAST(:qvec AS vector({qdim}))"
        elif qdim == HNSW_HALFVEC_DIM and has_halfvec:
            dist_expr = f"(s.embedding::halfvec({HNSW_HALFVEC_DIM})) <=> CAST(:qvec AS halfvec({HNSW_HALFVEC_DIM}))"
        else:
            dist_expr = "s.embedding <=> CAST(:qvec AS vector)"
        semantic_sql = f"""
            sem_top AS (
                SELECT s.scope_id, s.item_id, s.revision,
                       1.0 - ({dist_expr}) AS semantic_score,
                       ({dist_expr}) AS dist
                FROM yp_memory_projection s
                WHERE s.tenant_id = :tenant_id
                  AND s.index_generation = :generation
                  AND s.scope_id IN :scope_ids
                  AND s.is_deleted = 0
                  AND s.embedding IS NOT NULL
                  AND s.embedding_key = :embedding_key
                  AND vector_dims(s.embedding) = :qdim
                ORDER BY {dist_expr}
                LIMIT :candidate_limit
            ),
            sem_ranked AS (
                SELECT scope_id, item_id, revision, semantic_score,
                       ROW_NUMBER() OVER (ORDER BY dist ASC, item_id ASC) AS rnk
                FROM sem_top
            )"""
        params.update(
            {
                "qvec": encode_embedding(query.query_embedding),
                "embedding_key": query.embedding_key,
                "qdim": qdim,
            }
        )
    else:
        semantic_sql = """
            sem_ranked AS (
                SELECT 0::bigint AS scope_id, 0::bigint AS item_id, 0::int AS revision, 0.0::float8 AS semantic_score, 0::bigint AS rnk
                WHERE false
            )"""

    sql = f"""
        WITH
        {lexical_sql},
        {semantic_sql},
        fused AS (
            SELECT COALESCE(l.scope_id, v.scope_id) AS scope_id,
                   COALESCE(l.item_id, v.item_id) AS item_id,
                   COALESCE(l.revision, v.revision) AS revision,
                   COALESCE(l.lexical_score, 0.0) AS lexical_score,
                   COALESCE(v.semantic_score, 0.0) AS semantic_score,
                   COALESCE(1.0 / (:rrf_k + l.rnk), 0.0) + COALESCE(1.0 / (:rrf_k + v.rnk), 0.0) AS fused_score
            FROM lex_ranked l
            FULL OUTER JOIN sem_ranked v ON l.item_id = v.item_id
        )
        SELECT scope_id, item_id, revision, lexical_score, semantic_score, fused_score
        FROM fused
        ORDER BY fused_score DESC, item_id ASC
        LIMIT :limit
    """
    return sql, params


class PgHybridMemoryIndex(_SameDatabaseProjectionStore):
    """PostgreSQL 同库混合检索：pg_trgm GIN 词法 + 原生 pgvector HNSW 余弦，在 SQL CTE 内完成 RRF 融合。"""

    name = "pg_hybrid"

    def __init__(self, deps: MemoryIndexDeps) -> None:
        super().__init__(deps)
        self._extensions: frozenset[str] | None = None
        self._has_halfvec: bool = False

    async def available_extensions(self, tenant_id: int) -> frozenset[str]:
        """探测并缓存已安装的 pg_trgm / vector 扩展及 halfvec 类型可用性。"""
        if self._extensions is None:
            with tenant_scope(tenant_id):
                async with self._deps.sessions() as db:
                    rows = await db.execute(text("SELECT extname FROM pg_extension WHERE extname IN ('pg_trgm', 'vector')"))
                    self._extensions = frozenset(str(r[0]) for r in rows)
                    if "vector" in self._extensions:
                        halfvec_reg = await db.scalar(text("SELECT to_regtype('halfvec') IS NOT NULL"))
                        self._has_halfvec = bool(halfvec_reg)
                    else:
                        self._has_halfvec = False
        return self._extensions

    def reset_capabilities(self) -> None:
        """扩展安装或卸载后重新探测。"""
        self._extensions = None
        self._has_halfvec = False

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
        if not query.scope_ids or query.limit <= 0:
            return []
        extensions = await self.available_extensions(query.tenant_id)
        has_trgm = "pg_trgm" in extensions
        has_vector = "vector" in extensions
        has_lexical = bool(query.text.strip())
        use_vector = has_vector and query.query_embedding is not None and query.embedding_key is not None
        if not has_lexical and not use_vector:
            return []

        sql, params = build_pg_hybrid_search_sql(
            query,
            has_trgm=has_trgm,
            has_vector=has_vector,
            has_halfvec=self._has_halfvec,
            max_query_terms=self._deps.max_query_terms,
        )
        stmt = text(sql).bindparams(bindparam("scope_ids", expanding=True))
        with tenant_scope(query.tenant_id):
            async with self._deps.sessions() as db:
                rows = (await db.execute(stmt, params)).all()
        return _candidates(rows)


class SqliteLexicalMemoryIndex(_SameDatabaseProjectionStore):
    """SQLite 纯词法检索：在 SQL 内按中文二元组与拉丁词命中率及完整子串评分并排名。"""

    name = "sqlite_lexical"

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
        raw = query.text.strip()
        if not query.scope_ids or query.limit <= 0 or not raw:
            return []
        terms = lexical_terms(raw, max_terms=self._deps.max_query_terms)
        params: dict[str, object] = {
            "tenant_id": query.tenant_id,
            "generation": query.index_generation,
            "scope_ids": list(query.scope_ids),
            "q": raw.lower(),
            "rrf_k": RRF_K,
            "limit": int(query.limit),
        }
        hit_exprs: list[str] = []
        for idx, term in enumerate(terms):
            params[f"t{idx}"] = term
            hit_exprs.append(f"(CASE WHEN instr(lower(search_text), :t{idx}) > 0 THEN 1.0 ELSE 0.0 END)")
        hits_sql = " + ".join(hit_exprs) if hit_exprs else "0.0"
        n_terms = max(1, len(terms))
        sql = f"""
            WITH scoped AS (
                SELECT scope_id, item_id, revision,
                       ({hits_sql}) AS term_hits,
                       instr(lower(search_text), :q) > 0 AS exact_hit
                FROM yp_memory_projection
                WHERE tenant_id = :tenant_id
                  AND index_generation = :generation
                  AND scope_id IN :scope_ids
                  AND is_deleted = 0
            ),
            lex AS (
                SELECT scope_id, item_id, revision,
                       (term_hits / {n_terms}.0) * {TERM_WEIGHT} + (CASE WHEN exact_hit THEN {EXACT_WEIGHT} ELSE 0.0 END) AS lexical_score
                FROM scoped
                WHERE term_hits > 0 OR exact_hit
            ),
            ranked AS (
                SELECT scope_id, item_id, revision, lexical_score,
                       ROW_NUMBER() OVER (ORDER BY lexical_score DESC, item_id) AS rnk
                FROM lex
            )
            SELECT scope_id, item_id, revision, lexical_score, 0.0 AS semantic_score, 1.0 / (:rrf_k + rnk) AS fused_score
            FROM ranked
            ORDER BY rnk
            LIMIT :limit
        """
        stmt = text(sql).bindparams(bindparam("scope_ids", expanding=True))
        with tenant_scope(query.tenant_id):
            async with self._deps.sessions() as db:
                rows = (await db.execute(stmt, params)).all()
        return _candidates(rows)


def build_same_database_memory_index(deps: MemoryIndexDeps, *, dialect_name: str) -> PgHybridMemoryIndex | SqliteLexicalMemoryIndex:
    """按数据库方言选择同库检索插件。"""
    if dialect_name == "postgresql":
        return PgHybridMemoryIndex(deps)
    return SqliteLexicalMemoryIndex(deps)
