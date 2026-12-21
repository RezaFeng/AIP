# -*- coding: utf-8 -*-
"""同库记忆检索插件：直接查 yp_memory_item（PG 真 SQL CTE 双路 RRF；非 PG 测试方言轻量词法查询）。

只在 ``(tenant_id, scope_id IN :scope_ids, state = 'active', is_deleted = 0)`` 授权范围内由数据库完成
评分与排序，仅向 Python 返回 Top-K 引用元组，不把范围内文本整体拉入进程内存。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import re

from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.tenant import tenant_scope
from app.services.memory.protocols import ScopedSearchQuery, ScoredMemoryCandidate
from app.services.memory.store_pg import build_search_text, encode_embedding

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
    """构建直接查询 ``yp_memory_item`` 的 PostgreSQL 真索引化双路 RRF SQL 与参数。"""
    use_vector = has_vector and query.query_embedding is not None and query.embedding_key is not None
    terms = list(lexical_terms(query.text, max_terms=max_query_terms))
    has_lexical = bool(query.text.strip())
    candidate_limit = max(int(query.limit) * 4, 32)
    params: dict[str, object] = {
        "tenant_id": query.tenant_id,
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
                SELECT s.scope_id, s.id AS item_id, s.revision, s.search_text
                FROM yp_memory_item s
                WHERE s.tenant_id = :tenant_id
                  AND s.scope_id IN :scope_ids
                  AND s.state = 'active'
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
                SELECT s.scope_id, s.id AS item_id, s.revision,
                       1.0 - ({dist_expr}) AS semantic_score,
                       ({dist_expr}) AS dist
                FROM yp_memory_item s
                WHERE s.tenant_id = :tenant_id
                  AND s.scope_id IN :scope_ids
                  AND s.state = 'active'
                  AND s.is_deleted = 0
                  AND s.embedding IS NOT NULL
                  AND s.embedding_key = :embedding_key
                  AND s.embedding_revision = s.revision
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


async def search_item_lexical_sqlite(deps: MemoryIndexDeps, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
    """非 PG 测试方言轻量词法检索：直接查询 ``yp_memory_item.search_text``。"""
    raw = query.text.strip()
    if not query.scope_ids or query.limit <= 0 or not raw:
        return []
    terms = lexical_terms(raw, max_terms=deps.max_query_terms)
    params: dict[str, object] = {
        "tenant_id": query.tenant_id,
        "scope_ids": list(query.scope_ids),
        "q": raw.lower(),
        "rrf_k": RRF_K,
        "limit": int(query.limit),
    }
    hit_sql = " + ".join(f"(CASE WHEN instr(lower(search_text), :t{i}) > 0 THEN 1.0 ELSE 0.0 END)" for i in range(len(terms))) or "0.0"
    for idx, term in enumerate(terms):
        params[f"t{idx}"] = term
    sql = f"""
        WITH lex AS (
            SELECT scope_id, id AS item_id, revision,
                   (({hit_sql}) / {max(1, len(terms))}.0) * {TERM_WEIGHT}
                   + (CASE WHEN instr(lower(search_text), :q) > 0 THEN {EXACT_WEIGHT} ELSE 0.0 END) AS lexical_score
            FROM yp_memory_item
            WHERE tenant_id = :tenant_id AND scope_id IN :scope_ids AND state = 'active' AND is_deleted = 0
        ),
        ranked AS (
            SELECT scope_id, item_id, revision, lexical_score, ROW_NUMBER() OVER (ORDER BY lexical_score DESC, item_id) AS rnk
            FROM lex WHERE lexical_score > 0
        )
        SELECT scope_id, item_id, revision, lexical_score, 0.0 AS semantic_score, 1.0 / (:rrf_k + rnk) AS fused_score
        FROM ranked ORDER BY rnk LIMIT :limit
    """
    stmt = text(sql).bindparams(bindparam("scope_ids", expanding=True))
    with tenant_scope(query.tenant_id):
        async with deps.sessions() as db:
            return _candidates((await db.execute(stmt, params)).all())


class PgHybridMemoryIndex:
    """单表同库记忆检索实现：PG 走 pg_trgm GIN + pgvector HNSW 双路 RRF；非 PG 测试方言走轻量词法查询。"""

    name = "pg_hybrid"

    def __init__(self, deps: MemoryIndexDeps, *, dialect_name: str = "postgresql") -> None:
        self._deps = deps
        self._dialect_name = dialect_name
        self._extensions: frozenset[str] | None = None
        self._has_halfvec: bool = False

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
        return build_search_text(subject, content, applies_when)

    async def available_extensions(self, tenant_id: int) -> frozenset[str]:
        """探测并缓存已安装的 pg_trgm / vector 扩展及 halfvec 类型可用性。"""
        if self._extensions is None:
            with tenant_scope(tenant_id):
                async with self._deps.sessions() as db:
                    rows = await db.execute(text("SELECT extname FROM pg_extension WHERE extname IN ('pg_trgm', 'vector')"))
                    self._extensions = frozenset(str(r[0]) for r in rows)
                    if "vector" in self._extensions:
                        self._has_halfvec = bool(await db.scalar(text("SELECT to_regtype('halfvec') IS NOT NULL")))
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
        if self._dialect_name != "postgresql":
            return await search_item_lexical_sqlite(self._deps, query)
        extensions = await self.available_extensions(query.tenant_id)
        has_trgm = "pg_trgm" in extensions
        has_vector = "vector" in extensions
        if not query.text.strip() and not (has_vector and query.query_embedding is not None and query.embedding_key is not None):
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
                return _candidates((await db.execute(stmt, params)).all())


def build_same_database_memory_index(deps: MemoryIndexDeps, *, dialect_name: str) -> PgHybridMemoryIndex:
    """构造单表同库记忆检索插件。"""
    return PgHybridMemoryIndex(deps, dialect_name=dialect_name)
